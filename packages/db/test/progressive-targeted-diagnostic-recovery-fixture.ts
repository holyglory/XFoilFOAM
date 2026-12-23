import { createHash, randomUUID } from "node:crypto";
import { is, sql } from "drizzle-orm";
import { PgDialect, PgTransaction } from "drizzle-orm/pg-core";
import { expect, vi } from "vitest";
import type { DB } from "../src/client";
import { analysisContentHash } from "../src/analysis-target";
import { claimProgressiveCfdBatch, type ProgressiveCfdLease } from "../src/progressive-cfd";
import { materializeProgressiveCfdExecution } from "../src/progressive-cfd-execution";
import { assertProgressiveCfdEvidenceJob } from "../src/progressive-cfd-evidence";
import { progressiveMaterialDomainRecipe, progressiveUnsteadyRecipe } from "../src/progressive-cfd-numerical-recovery";
import { requeueProgressiveCompletionRetries } from "../src/progressive-completion-retry";
import { retryTerminalProgressiveNoEvidenceGaps } from "../src/progressive-cfd-recovery";
import { processDiagnosticRetryReviews } from "../src/progressive-diagnostic-retry-reviews";
import { bindProgressiveRemoteDispatch } from "../src/progressive-remote-dispatch";
import type { ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import { progressiveReportedPointSources, validateProgressiveRemoteReport, type ProgressiveRemoteReport } from "../src/progressive-remote-report";
import { issueProgressiveRemoteDiagnosticReceipts } from "../src/progressive-remote-diagnostic-receipts";
import type { ProgressiveRemoteEvidenceDelivery } from "../src/progressive-remote-evidence-receipts";
import { readProgressiveEvidenceCustodyReceipt } from "../src/progressive-evidence-custody";
import * as reportProtocol from "../src/progressive-remote-report";
import { installProgressiveReportArchiveReader } from "../src/progressive-report-reader";
import { archiveReportFixture } from "../test-support/progressive-report-archive-fixture";
import { recoverTargetedDiagnosticRetries } from "../src/progressive-targeted-diagnostic-recovery";
import { readTargetedDiagnosticState } from "../src/progressive-targeted-diagnostic-state";
import { composeProgressiveCfdJob } from "../../../apps/sweeper/src/progressive-cfd-jobs";
import { applyProgressiveRemoteProgress } from "../../../apps/sweeper/src/progressive-remote-progress";
import { settleProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-settlement";
import { classifyRetainedProgressiveEvidence } from "../../../apps/sweeper/src/progressive-retained-classification";
import { REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION } from "../../../apps/sweeper/src/build-request";
import { withProgressiveSyncApi } from "../../../apps/api/test/progressive-polar-import-fixture";
import { FINITE_D_DICTIONARIES, FINITE_D_STARTUP } from "../../engine-client/src/fast-wake-hold";
import { archivedMomentumDictionary } from "./progressive-archive-data";
import { progressiveRemoteEvidenceResult } from "./progressive-remote-evidence-fixture";
import { activateFastPassPolicy, previewFastPassPolicy } from "../src/progressive-fast-pass-policy";
import { activateFastWakePolicy, disableFastWakePolicy, previewFastWakePolicy } from "../src/progressive-fast-wake-policy";
import { applyPausedFastPassRefresh, previewPausedFastPassRefresh, refreshFastPassTargets } from "../src/progressive-fast-pass-planner";
import { fastRansCreditSql } from "../src/progressive-fast-rans-credit";
import { fastWakeHeadsSql, FAST_WAKE_MESHER } from "../src/progressive-fast-wake";
import { isFastWakeRequestV1 } from "../../engine-client/src/fast-wake";
import { progressiveRemotePointProjection } from "../src/progressive-remote-point-projection";
import { assertFastPilotPoint } from "../../engine-client/src/fast-wake-hold";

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

async function compose(db: DB, envelope: Pick<Envelope,"solverId">, leases: ProgressiveCfdLease[],
                       fastWakeVersion?: number | null, fastRhoTailVersion?: number) {
  const execution = await materializeProgressiveCfdExecution(db, leases[0]);
  const [pool] = await db.execute(sql`SELECT id,enabled FROM solver_execution_pools
    WHERE solver_implementation_id=${execution.revision.solverImplementationId} ORDER BY id LIMIT 1`);
  expect(pool).toBeTruthy();
  await db.execute(sql`UPDATE solver_execution_pools SET enabled=true WHERE id=${pool.id}::uuid`);
  try {
    return await composeProgressiveCfdJob(db, leases, {
      cpuSlots: 1, meshRecoveryVersion: 3, solverBudgetVersion: 2, localTimeStepVersion: 1, fastWakeVersion, fastRhoTailVersion,
      uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION, remoteSolverId: envelope.solverId,
    });
  } finally {
    await db.execute(sql`UPDATE solver_execution_pools SET enabled=${pool.enabled} WHERE id=${pool.id}::uuid`);
  }
}

async function bindNext(db: DB, previous: Pick<Envelope,"solverId">, leases: ProgressiveCfdLease[],
                        fastWakeVersion?: number | null, fastRhoTailVersion?: number) {
  const composed = await compose(db, previous, leases, fastWakeVersion, fastRhoTailVersion);
  // Each steady submission follows its own angle scope.
  expect(composed.request.solver).toMatchObject({
    force_transient: false,
    rans_failure_policy: leases.length > 1 ? "abort_for_precalc" : "continue",
  });
  expect(composed.request.aoa?.angles).toEqual(leases.map(unit => unit.alpha).sort((a, b) => a - b));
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

function pilotGuardError({request:{solver}}:Envelope) {
  return solver?.fast_finite_d_version != null ? /FAST finite D hold guard/ :
    solver?.fast_gas_selector_version != null ? /FAST gas selector hold guard/ :
    solver?.fast_rho_tail_version != null ? /FAST rho tail hold guard/ : /FAST wake hold guard/;
}

async function deliver(db: DB, envelope: Envelope, reports: ProgressiveRemoteReport[], refused?: ProgressiveRemoteReport) {
  // Independent parents remain registered together. Each credential must
  // authenticate exactly its own solver, including later deliveries.
  const token = `isolated-targeted-diagnostic-recovery-${envelope.solverId}`;
  await db.execute(sql`UPDATE sync_api_settings SET enabled=true WHERE id=1`);
  await db.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type IN ('polars','sweeps')`);
  await db.execute(sql`UPDATE registered_remote_solvers SET auth_token_hash=${createHash("sha256").update(token).digest("hex")}
    WHERE id=${envelope.solverId}::uuid`);
  await withProgressiveSyncApi(db, async app => {
    if (refused) {
      const response = await app.inject({ method: "POST",
        url: `/api/sync/v1/progressive-executions/${envelope.scope.executionId}/reports`,
        headers: { "x-xfoilfoam-solver-token": token }, payload: { promiseId: envelope.promiseId, report: refused } });
      expect(response.statusCode, response.body).toBe(409);
      expect(response.json().error).toMatch(pilotGuardError(envelope));
      expect(await db.execute(sql`SELECT 1 FROM progressive_remote_reports
        WHERE sim_job_id=${envelope.scope.executionId}::uuid`)).toEqual([]);
    }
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
  options: { originalSweep?: boolean; omitLast?: boolean; unstructured?: boolean; omitTerminal?: boolean;
    infrastructureSibling?: boolean; cold?: boolean; failedJob?: boolean } = {}) {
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
    ...(options.cold !== undefined ? { method_key:"openfoam.rans", first_order_fallback:options.cold } : {}),
    fidelity: "rans" as const,cl: null,cd: null,cm: null,converged: false,unsteady: false,
    error: options.unstructured ? "Isolated FOAM FATAL ERROR simpleFoam hard_solver text" : "Isolated signed diagnostic fixture",
    failure_disposition: options.unstructured ? undefined
      : options.infrastructureSibling && unit.unitId===envelope.scope.units.at(-1)!.unitId ? "infrastructure" as const : failure,
    evidence_artifacts: [],solver_active_seconds: 7 }));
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
  final.status.state = options.failedJob ? "failed" : "completed";
  final.result!.state = options.failedJob ? "failed" : "completed";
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
  for (const receipt of receipts) {
    const source = progressiveReportedPointSources(earlier.result!).find(source => source.contentSignature===receipt.pointContentSignature)!;
    const kind = options.infrastructureSibling && source.point.aoa_deg===envelope.scope.units.at(-1)!.alpha
      ? "infrastructure" : failure;
    expect(receipt).toMatchObject({
      version: kind === "material_domain" ? 1 : 2,sequence: 1,reportContentSignature: analysisContentHash(earlier),
      ...(kind === "material_domain" ? {} : { failureKind: kind }),
    });
  }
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

async function pending(db: DB, envelope: Envelope, automatic = false) {
  const [job] = await db.execute(sql`SELECT campaign_id FROM sim_jobs WHERE id=${envelope.scope.executionId}::uuid`);
  expect(await requeueProgressiveCompletionRetries(db, {
    campaignId: String(job.campaign_id),expectedCount: envelope.scope.units.length,
    unitIds: envelope.scope.units.map(unit => unit.unitId),
  })).toEqual({ requeued: envelope.scope.units.length });
  if (!automatic) {
    // These existing operator-selector journeys model an explicitly reviewed
    // historical backlog, which predates automatic review enrollment. Remove
    // only its ephemeral scheduling obligations; all signed reports, receipts,
    // history, eligibility, budgets and selector assertions remain intact.
    await db.execute(sql`DELETE FROM progressive_diagnostic_retry_reviews WHERE unit_id IN (${unitIds(envelope)})`);
  }
}

async function claim(db: DB, envelope: Envelope, recoveryOnly = false, registered = true, fastWakeVersion?: number | null) {
  const [unit] = await db.execute(sql`SELECT work_id FROM progressive_cfd_units WHERE id=${envelope.scope.units[0].unitId}::uuid`);
  return claimProgressiveCfdBatch(db, {
    owner: "targeted-diagnostic-acceptance",leaseSeconds: 120,maximumUnits: envelope.scope.units.length,
    preferredWorkId: String(unit.work_id),solverBudgetVersion: 2,localTimeStepVersion: 1,fastWakeVersion,
    ...(registered ? { remoteSolverId: envelope.solverId } : {}),
    ...(recoveryOnly ? { allowedSolverFamilies: ["pimpleFoam","rhoPimpleFoam"] as const } : {}),
  });
}

type RetainWakeArchive = (db: DB, delivery: ProgressiveRemoteEvidenceDelivery & { resultAttemptId: string },
  fixture: { manifest: Buffer; evidenceBase: string }) => Promise<void>;

const clippedLine = "pressureControl: p max 2.10123e+05\n";

function pilotArchive(slug: string, rho: boolean, end: number, solver: NonNullable<Envelope["request"]["solver"]>, selected?: "stock" | "segmented",
  trigger?: "none" | "enthalpy" | "stock_sonic", clipped = false, history?: {job:string; speed:number},
  compact = false, wrongOrder = false) {
  const file = (path: string, role: string, bytes: string) => ({
    path, role, byteSize: Buffer.byteLength(bytes), sha256: createHash("sha256").update(bytes).digest("hex"),
  });
  const coefficients = (start: number, end: number) => file(
    `openfoam/postProcessing/forceCoeffs1/${start}/coefficient.dat`, "force_coefficients",
    "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)\n" +
    Array.from({ length: end - start }, (_, i) => `${start + i + 1} 0.03 0 0 0.4 0 0 0 0 0 0 0 0\n`).join(""));
  const log = file(`openfoam/logs/${slug}/log.a0`, "log", clipped
    ? "Exec   : rhoSimpleFoam\npressureControl\npMax 202650\npMin 10132.5\nStarting time loop\n" +
      [1,2,3].map(step=>"Time = "+step+"\n" +
        "GAMG: Solving for p, Initial residual = 0.1, Final residual = 1e-5, No Iterations 4\n".repeat(2)).join("") +
      clippedLine
    : "isolated marched SIMPLE log\n" + (history ? `execution ${history.job}\n` : ""));
  const initial = coefficients(0, end - 200);
  const final = coefficients(end - 200, end);
  // Keep the log first and the final force segment last on the wake path.
  const finite = solver.fast_finite_d_version===1;
  const dictionary = archivedMomentumDictionary(solver, wrongOrder);
  const files = clipped ? [log, dictionary] : [log, dictionary, initial, final];
  if (finite) {
    // The test broker consumes member descriptors. Fixed native digests come
    // from the reviewed D input contract, as with archivedMomentumDictionary.
    for (const [name,sha256] of Object.entries(FINITE_D_DICTIONARIES)) {
      if (name==="system/fvSchemes") continue;
      const member = file("openfoam/"+name,"dictionary","fixture "+name);
      files.push(sha256 ? {...member,sha256} : member);
    }
    files.push(file("openfoam/"+FINITE_D_STARTUP,"quality_evidence",JSON.stringify({
      version:1, execution_id:slug, startup_files:files.filter(f=>f.path.startsWith("openfoam/fast_finite_d/")),
    })));
    files.push(file("openfoam/constant/numericalExecution.json","dictionary",JSON.stringify({fast_finite_d:{
      version:1,recipe_id:"openfoam-fast-finite-d-v1",maximum_iterations:2300,maximum_solver_seconds:900,
      mesher:"blockmesh-cgrid-finite-compact-v1",cache_version:"finite-edge-compact-v1",
      pressure_relaxation:0.3,velocity_relaxation:0.45,initialization:"cold_streamfunction",inner_chords:0.55,outer_chords:8,
    }})));
  } else if (rho) files.push(file("openfoam/constant/numericalExecution.json", "dictionary",
    JSON.stringify({ [selected ? "fast_gas_selector" : "fast_rho_tail"]: { version: trigger || compact ? 2 : 1, maximum_iterations: end,
      ...(compact ? {recipe_id:"openfoam-fast-rho-tail-v2",mesher:"blockmesh-cgrid-finite-compact-v1",
        cache_version:"finite-edge-compact-v1",initialization:"cold_potential",maximum_solver_seconds:900} : {}) } })));
  const selection = selected && file("openfoam/fast_gas_selector/selection.json","quality_evidence",
    JSON.stringify({ version:trigger ? 2 : 1, selected, trigger }));
  let stockDecision: ReturnType<typeof file> | undefined;
  let selectedGate: ReturnType<typeof file> | undefined;
  const projectionAttempt = history?.job.replaceAll("-","") ?? "1".repeat(32);
  if (rho && !finite) {
    const root = `openfoam/pressure_initialization/${slug}/attempt-${projectionAttempt}/`;
    const speed = history?.speed ?? (compact ? 90 : 166);
    const fields = {
      "U.freestream":`internalField uniform (${speed} 0 0);`,
      "U.potential":`internalField nonuniform List<vector> 2 ((${speed} 0 0) (305 0 0));`,
      "U.applied":`internalField nonuniform List<vector> 2 ((${speed} 0 0) (305 0 0));`,
      "original/0/T":"internalField uniform 288.15;", "original/0/p":"internalField uniform 101325;",
      "original/constant/thermophysicalProperties":"thermo janaf;",
    };
    for (const [field,bytes] of Object.entries(fields)) files.push(file(root + field,"dictionary",bytes));
    files.push(file(root + "log.potentialFoam","log","Calculating potential flow\nEnd\n"));
    files.push(file(root + "pressure-initialization.json","quality_evidence",JSON.stringify({ version:3,applied:true })));
    if (trigger) {
      // The signed engine shape includes one mesh per attempted projection.
      // Keep stock disjoint from the chosen tree even at the same physical cell.
      const grid = (base:string) => {
        files.push(file(base+"mesh_evidence/manifest.json","mesh_evidence",JSON.stringify({base})));
        files.push(file(base+"mesh_evidence/logs/log.checkMesh","mesh_evidence","Mesh OK"));
        for (const part of ["boundary","faces.gz","neighbour","owner","points"])
          files.push(file(base+"constant/polyMesh/"+part,"mesh",base+part));
      };
      grid("openfoam/");
      selectedGate = file(root+selected+"-subsonic-v2.json","quality_evidence",
        JSON.stringify({version:2,selected,subsonic:true}));
      files.push(selectedGate);
      stockDecision = selectedGate;
      if (trigger !== "none") {
        const stock = "openfoam/fast_gas_selector/stock/";
        const initial = stock+"pressure_initialization/attempt-"+"2".repeat(32)+"/";
        grid(stock);
        files.push(file(stock+"constant/numericalExecution.json","dictionary",JSON.stringify({version:2})));
        const potential = trigger==="enthalpy" ? "internalField uniform (900 0 0);" : "internalField uniform (390 0 0);";
        const applied = trigger==="enthalpy" ? fields["U.freestream"] : potential;
        const decision = JSON.stringify({version:3,applied:trigger==="stock_sonic",trigger});
        for (const [field,bytes] of Object.entries({...fields,"U.potential":potential,"U.applied":applied}))
          files.push(file(initial+field,"dictionary",bytes));
        files.push(file(initial+"log.potentialFoam","log","Calculating potential flow\nEnd\n"),
          file(initial+"pressure-initialization.json","quality_evidence",decision),
          file(stock+"pressure-initialization.json","quality_evidence",decision),file(stock+"0/U","dictionary",applied));
        stockDecision = file(initial+(trigger==="enthalpy" ? "stock-enthalpy" : "stock-sonic")+"-refusal-v2.json",
          "quality_evidence",JSON.stringify({version:2,trigger,physical_iterations:0}));
        files.push(stockDecision);
      }
    } else if (selected !== "segmented")
      files.push(file(root + (selected ? "stock-subsonic-v1.json" : "rho-tail-subsonic-v1.json"),"quality_evidence",
        JSON.stringify({ version:1,guard:"conserved_total_enthalpy_subsonic_v1",gate:{subsonic:true} })));
    else files.push(file("openfoam/fast_gas_selector/stock/pressure-initialization.json","quality_evidence",
      JSON.stringify({ version:3,applied:false,fallback_reason:"exceeds_available_stagnation_enthalpy" })));
  }
  if (compact) {
    const mesh = "openfoam/mesh_evidence/";
    files.push(file(mesh+"manifest.json","mesh_evidence",JSON.stringify({
      actualMesh:{mesher:{name:"blockmesh-cgrid-finite-compact-v1",cacheVersion:"finite-edge-compact-v1"},
        params:{target_y_plus:40},nCells:2},source:{cacheHit:false},attempts:[{qaVerified:true}]})));
    for (const name of ["logs/log.checkMesh","logs/log.blockMesh","system/blockMeshDict"])
      files.push(file(mesh+name,"mesh_evidence",name));
    for (const name of ["boundary","faces.gz","neighbour","owner","points"])
      files.push(file("openfoam/constant/polyMesh/"+name,"mesh",name));
    if (!finite) files.push(file("openfoam/constant/thermophysicalProperties","dictionary","thermo janaf;"),
      file(`openfoam/logs/${slug}/pressure-initialization.json`,"quality_evidence",JSON.stringify({ version:3,applied:true })));
    if (!clipped) {
      files.push(file("openfoam/postProcessing/yPlus/0/yPlus.dat","y_plus",`${end} airfoil 30 55 42`),
        file(`VTK/${slug}_${end}/internal.vtu`,"vtk_window","<VTKFile/>"));
      for (const [field,content] of [["U",finite ? "(166 0 0)" : "(90 0 0)"],["T","288.15"],["p","101325"]])
        files.push(file(`time_directories/${end}/${field}`,"time_directory",`internalField uniform ${content};`));
    }
  }
  if (selection) files.push(selection);
  const manifest = Buffer.from(JSON.stringify({ files }));
  const evidenceBase = "a0/evidence";
  const artifacts = [file("evidence_manifest.json", "manifest", manifest.toString()), ...files]
    .map(entry => ({ kind: entry.role==="quality_evidence" || entry.role==="y_plus" ? "field_data" : entry.role, role: entry.role === "manifest" ? "evidence" : entry.role, path: `${evidenceBase}/${entry.path}`,
      mime_type: entry.role === "manifest" || entry.role === "quality_evidence" ? "application/json" : "text/plain",
      sha256: entry.sha256, byte_size: entry.byteSize }));
  return { manifest, evidenceBase, artifacts, log, initial, final, selection, selectedGate, stockDecision, projectionAttempt };
}

async function exerciseFastPilotReport(db: DB, envelope: Envelope, archive: RetainWakeArchive,
  scenario: "rejected" | "wrong-order" | "pressure-stop" | "changed-log" | "changed-mesh" | "changed-final" | "changed-startup" | "changed-selection" | "changed-stock" | "changed-gate" | "accepted-sonic" | "accepted-stock" | "accepted" | "accepted-history",
  options: { afterArchive?: (connection: DB, delivery: ProgressiveRemoteEvidenceDelivery & {resultAttemptId:string}) => Promise<void> } = {}) {
  const mismatch = scenario.startsWith("changed-");
  const clipped = scenario === "pressure-stop";
  const hold = !clipped && scenario !== "rejected";
  const { solverId,promiseId,scope:{ executionId,units:[unit] } } = envelope;
  const result = progressiveRemoteEvidenceResult(envelope);
  result.mesh_recovery_version = 3;
  result.state = clipped ? "failed" : "completed";
  const polar = result.polars[0];
  polar.reynolds = polar.speed*polar.chord/envelope.request.fluid!.kinematic_viscosity!;
  const point = polar.attempts![0];
  const gas = envelope.request.solver?.fast_gas_selector_version;
  const v2 = gas===2;
  const finite = envelope.request.solver?.fast_finite_d_version===1;
  const compact = finite || envelope.request.solver?.fast_rho_tail_version === 2;
  const rho = !!gas || compact || envelope.request.solver?.fast_rho_tail_version === 1;
  const selected = scenario === "accepted-stock" ? "stock" : "segmented";
  const trigger = selected==="stock" ? "none" : clipped || scenario==="accepted-sonic" || scenario==="changed-stock" ? "stock_sonic" : "enthalpy";
  const projectionDecision = v2 ? `/${selected}-subsonic-v2.json` : !gas ? "/rho-tail-subsonic-v1.json" : selected === "stock"
    ? "/stock-subsonic-v1.json" : "/fast_gas_selector/stock/pressure-initialization.json";
  const guard = finite ? "fast_finite_d_hold_guard" : gas ? "fast_gas_selector_hold_guard" : rho ? "fast_rho_tail_hold_guard" : "fast_wake_hold_guard";
  const guardError = pilotGuardError(envelope);
  const end = rho ? 2300 : 1000;
  const history = scenario==="accepted-history" ? {job:executionId,speed:polar.speed} : undefined;
  if (rho) {
    point.case_slug = history || compact ? `c${String(polar.chord).replace(".","p")}_u${polar.speed}` : "c0p05_u166";
    point.solver_budget = { version: 1, scope: "physical_case_v1", limit_seconds: 900, exhausted: false };
  }
  const fixture = pilotArchive(point.case_slug!,rho,end,envelope.request.solver!,gas ? selected : undefined,v2 ? trigger : undefined,clipped,history,compact,scenario === "wrong-order");
  const pin = (path:string) => fixture.artifacts.find(a => a.path==="a0/evidence/"+path)!;
  const compactPins = {mesh_manifest_sha256:"openfoam/mesh_evidence/manifest.json",
    final_u_sha256:`time_directories/${end}/U`,final_t_sha256:`time_directories/${end}/T`,
    final_p_sha256:`time_directories/${end}/p`};
  if (compact) point.n_cells = 2;
  Object.assign(point,{ fidelity:"rans",method_key:"openfoam.rans",converged:hold,stalled:!hold,error:null,cm:0,frame_track:null,
    steady_history:null,quality_warnings:[],iterations:end, failure_disposition:hold ? "none" : "hard_solver",
    evidence_artifacts:fixture.artifacts });
  if (hold) {
    const channel = (mean: number) => ({
      mean,min_value:mean,max_value:mean,peak_to_peak:0,relative_spread:0,
    });
    point.rans_hold_certificate = {
      reducer_version:"rans-hold-v1",sample_count:200,required_sample_count:200,
      start_iteration:end-199,end_iteration:end,relative_tolerance:0.0025,absolute_floor:0.001,certified:true,
      cl:channel(point.cl!),cd:channel(point.cd!),cm:channel(point.cm!),
    };
    const counters = {
      version:1,start_iteration:end-199,end_iteration:end,sample_count:200,
      k_bound_iterations:0,omega_bound_iterations:0,pressure_limited_iterations:0,
      log_sha256:fixture.log.sha256,coefficient_sha256:fixture.final.sha256,
    } as const;
    if (v2) point.fast_gas_selector_hold_guard = {
      ...counters,version:2,selected,trigger,selection_sha256:fixture.selection!.sha256,
      stock_decision_sha256:fixture.stockDecision!.sha256,selected_gate_sha256:fixture.selectedGate!.sha256,
    };
    else if (gas) point.fast_gas_selector_hold_guard = {...counters,selected,selection_sha256:fixture.selection!.sha256};
    else if (finite) point.fast_finite_d_hold_guard = {
      ...counters, max_local_mach:0.72, sonic_cells:0, startup_sha256:pin("openfoam/"+FINITE_D_STARTUP).sha256,
      mesh_manifest_sha256:pin(compactPins.mesh_manifest_sha256).sha256,
      final_u_sha256:pin(compactPins.final_u_sha256).sha256, final_t_sha256:pin(compactPins.final_t_sha256).sha256,
      final_p_sha256:pin(compactPins.final_p_sha256).sha256,
    };
    else if (compact) point.fast_rho_tail_hold_guard = {
      ...counters, version:2, max_local_mach:0.2645, sonic_cells:0,
      mesh_manifest_sha256:pin(compactPins.mesh_manifest_sha256).sha256,
      final_u_sha256:pin(compactPins.final_u_sha256).sha256, final_t_sha256:pin(compactPins.final_t_sha256).sha256,
      final_p_sha256:pin(compactPins.final_p_sha256).sha256,
    };
    else if (rho) point.fast_rho_tail_hold_guard = counters;
    else point.fast_wake_hold_guard = counters;
  } else if (clipped) {
    // Same failure shape as the engine /result endpoint. There is a native
    // archive but no force window, signed hold, or publishable polar point.
    const lineHash = createHash("sha256").update(clippedLine).digest("hex");
    Object.assign(point,{cl:null,cd:null,cm:null,iterations:null,rans_hold_certificate:null,
      quality_warnings:finite ? ["FAST finite D pressure intervention"] :
        [`FAST ${gas ? "gas selector" : "rho tail"} guard v${gas ?? envelope.request.solver?.fast_rho_tail_version ?? 1} rejected: pressure_limited`],
      error:finite ? "HardSolverError: FAST finite D pressure intervention" :
        `HardSolverError: pressure_limited at rhoSimpleFoam startup step 3, ${clippedLine.trim()} Pa, line_sha256=${lineHash}, exit=-15`});
  } else {
    point.rans_hold_certificate = null;
    point.quality_warnings = [gas ? "FAST gas selector refused" : rho ? `FAST rho tail guard v${envelope.request.solver?.fast_rho_tail_version} rejected: initialization_fallback`
      : "FAST wake hold guard v1 rejected: limited k=1 omega=0 pressure=0"];
  }
  polar.points = clipped ? [] : [point];
  const report: ProgressiveRemoteReport = {
    version:1,solverId,promiseId,executionId,assignmentSignature:envelope.contentSignature,sequence:1,
    status:{ job_id:executionId,state:result.state,completed_cases:1,total_cases:1,engine:result.engine,
      solver_budget_progress:{ version:1,job_id:executionId,observed_at:new Date().toISOString(),
        cases:[{ chord:polar.chord,speed:polar.speed,aoa_deg:unit.alpha,
          solver_active_seconds:1,limit_seconds:unit.activeBudgetSeconds,solver_running:false }] } },
    result,stopProof:{ version:1,job_id:executionId,execution_stopped:true,producer_stopped:true,
      namespace_verified:true,remaining:[],observed_at:new Date().toISOString(),error:null,
      fence:"terminal_result",ownership_basis:"recorded_execution_namespace" },
  };
  if (finite || envelope.fastRhoRollout) {
    const {validateProgressiveRemoteReport} = await import("../src/progressive-remote-report");
    for (const field of ["build_id","application_source_sha256"] as const) {
      const bad = structuredClone(report);
      bad.status.engine = {...bad.status.engine!,[field]:field==="build_id" ? "unreviewed-engine" : "a".repeat(64)};
      expect(()=>validateProgressiveRemoteReport(bad,envelope)).toThrow("reviewed worker runtime");
    }
  }
  let refused: ProgressiveRemoteReport | undefined;
  if (scenario==="changed-startup") {
    point.fast_finite_d_hold_guard!.startup_sha256 = pin("openfoam/"+FINITE_D_STARTUP).sha256 = "b".repeat(64);
  } else if (scenario==="changed-mesh" || scenario==="changed-final") {
    // The signed report and guard agree. Only independent archive custody
    // can detect this substitution, including when replaying the receipt.
    const signed = point.fast_finite_d_hold_guard ?? point.fast_rho_tail_hold_guard!;
    if (!("mesh_manifest_sha256" in signed)) throw Error("compact fixture required");
    const key = scenario==="changed-mesh" ? "mesh_manifest_sha256" : "final_p_sha256";
    signed[key] = pin(compactPins[key]).sha256 = "b".repeat(64);
  } else if (scenario==="changed-stock" || scenario==="changed-gate") {
    const signed = point.fast_gas_selector_hold_guard!;
    if (signed.version!==2) throw Error("v2 fixture required");
    const path = (scenario==="changed-stock" ? fixture.stockDecision : fixture.selectedGate)!.path;
    signed[scenario==="changed-stock" ? "stock_decision_sha256" : "selected_gate_sha256"] =
      fixture.artifacts.find(a=>a.path==="a0/evidence/"+path)!.sha256 = "b".repeat(64);
  } else if (scenario === "changed-selection") {
    point.fast_gas_selector_hold_guard!.selection_sha256 = fixture.artifacts.at(-1)!.sha256 = "b".repeat(64);
  } else if (scenario === "changed-log") {
    // Both signed fields agree. Only the actual verified archive disagrees.
    point[guard]!.log_sha256 = fixture.artifacts[1].sha256 = "b".repeat(64);
  } else if (hold) {
    refused = structuredClone(report);
    for (const p of [...refused.result!.polars[0].points, ...refused.result!.polars[0].attempts!])
      delete p[guard];
    await expect(reportProtocol.validateStoredProgressiveReport(refused, envelope)).rejects.toThrow(guardError);
    expect(() => reportProtocol.validateHistoricalProgressiveReport(refused, envelope)).toThrow(guardError);
    const [source] = progressiveReportedPointSources(refused.result!);
    expect(() => progressiveRemotePointProjection({ ...source, report: refused!, envelope })).toThrow(guardError);
    const proof = point[guard]!;
    if (rho) {
      const required = finite ? ["/"+FINITE_D_STARTUP, ...Object.keys(FINITE_D_DICTIONARIES).map(name=>"/"+name)] :
        [projectionDecision,"/log.potentialFoam","/U.applied","/U.potential","/U.freestream","/original/0/T"];
      if (compact) required.push(...Object.values(compactPins).map(path=>"/"+path),
        "/yPlus.dat","/internal.vtu","/log.checkMesh","/log.blockMesh","/system/blockMeshDict",
        "/constant/polyMesh/faces.gz", ...(finite ? [] : ["/openfoam/constant/thermophysicalProperties",
        `/logs/${point.case_slug}/pressure-initialization.json`]));
      if (v2 && selected==="segmented") required.push("/"+fixture.stockDecision!.path,"/stock/0/U",
        "/stock/constant/polyMesh/faces.gz","/stock/mesh_evidence/manifest.json","/stock/pressure-initialization.json");
      for (const suffix of required) {
        const missing = structuredClone(report);
        const first = fixture.artifacts.findIndex(a=>a.path.endsWith(suffix));
        const pruned = fixture.artifacts.filter((_,index)=>index!==first);
        expect(pruned).toHaveLength(fixture.artifacts.length - 1);
        for (const item of [...missing.result!.polars[0].points,...missing.result!.polars[0].attempts!])
          item.evidence_artifacts = pruned;
        await expect(reportProtocol.validateStoredProgressiveReport(missing,envelope)).rejects.toThrow(guardError);
        expect(() => reportProtocol.validateHistoricalProgressiveReport(missing,envelope)).toThrow(guardError);
        const [incomplete] = progressiveReportedPointSources(missing.result!);
        expect(() => progressiveRemotePointProjection({ ...incomplete, report:missing, envelope })).toThrow(guardError);
      }
    }
    const invalid = [
      ...(gas ? [{ selected:"fallback" }, { selected:null }, { selection_sha256:"b".repeat(64) },
        { selection_sha256:fixture.selection!.sha256.toUpperCase() }] : []),
      ...(v2 ? [{ trigger:"other" }, { trigger:trigger==="stock_sonic" ? "enthalpy" : "stock_sonic" },
        { stock_decision_sha256:"b".repeat(64) }, { selected_gate_sha256:null }] : []),
      ...(compact ? [{max_local_mach:1},{max_local_mach:1-1e-13},{max_local_mach:0},{max_local_mach:"0.3"},
        {sonic_cells:1},...Object.keys(compactPins).map(key=>({[key]:"f".repeat(64)}))] : []),
      ...(finite ? [{startup_sha256:"a".repeat(64)}] : []),
      { version:v2 || (compact && !finite) ? 1 : 2 }, { k_bound_iterations: 1 }, { omega_bound_iterations: 1 }, { pressure_limited_iterations: 1 },
      { sample_count: 199 }, { sample_count: "200" }, { start_iteration: 802, end_iteration: 1001 },
      { end_iteration: 1000.5 }, { end_iteration: Number.MAX_SAFE_INTEGER + 1 }, { extra: false },
      { log_sha256: "x".repeat(64) }, { log_sha256: proof.log_sha256.toUpperCase() },
      { log_sha256: "b".repeat(64) }, { coefficient_sha256: fixture.initial.sha256 },
    ];
    for (const change of invalid) {
      const altered = structuredClone(report);
      Object.assign(altered.result!.polars[0].attempts![0][guard]!, change);
      expect(() => validateProgressiveRemoteReport(altered, envelope)).toThrow(guardError);
    }
    const misplaced = fixture.artifacts.map(a => a.path.endsWith(`/attempt-${fixture.projectionAttempt}/U.applied`)
      ? {...a,path:a.path.replace(fixture.projectionAttempt,"2".repeat(32))} : a);
    if (rho && !finite) expect(misplaced.filter((a,i)=>a.path!==fixture.artifacts[i].path)).toHaveLength(1);
    for (const change of [{ iterations: 999 }, { first_order_fallback: true }, { rans_hold_certificate: null },
      { cm: 0.01 }, { case_slug: "other-case" },
      { evidence_artifacts: fixture.artifacts.slice(1) }, { evidence_artifacts: fixture.artifacts.slice(0, -1) },
      ...(rho ? [{ solver_active_seconds: 900 }, { solver_budget: null },
        { evidence_artifacts: fixture.artifacts.filter(a => a.role !== "force_coefficients") }] : []),
      ...(finite ? [
        {fast_rho_tail_hold_guard:proof},
        {evidence_artifacts:fixture.artifacts.map(a=>a.path.endsWith("/fvSolution") ? {...a,sha256:"c".repeat(64)} : a)},
        {evidence_artifacts:[...fixture.artifacts,{...fixture.log,path:"a0/evidence/openfoam/logs/x/log.potentialFoam"}]},
      ] : rho ? [
        { evidence_artifacts:misplaced },
        { evidence_artifacts:fixture.artifacts.map(a => a.path.endsWith(projectionDecision)
          ? {...a,path:a.path.replace(projectionDecision,gas ? "/rho-tail-subsonic-v1.json" : "/stock-subsonic-v1.json")} : a) },
        { evidence_artifacts:[...fixture.artifacts,fixture.artifacts.find(a=>a.path.endsWith("/U.potential"))] },
        { evidence_artifacts:fixture.artifacts.filter(a=>a.role!=="dictionary") },
        { evidence_artifacts:[...fixture.artifacts,fixture.artifacts.at(-1)] },
        { evidence_artifacts:fixture.artifacts.map(a=>a.role==="quality_evidence" ? {...a,kind:"dictionary"} : a) },
        { evidence_artifacts:fixture.artifacts.map(a=>a.role==="quality_evidence" ? {...a,role:"field_data"} : a) },
      ] : []),
      { evidence_artifacts: [...fixture.artifacts, fixture.artifacts[1]] }]) {
      const altered = structuredClone(report);
      Object.assign(altered.result!.polars[0].points[0], change);
      expect(() => validateProgressiveRemoteReport(altered, envelope)).toThrow(guardError);
    }
    const ordinary = { ...envelope.request, mesh: { ...envelope.request.mesh!, mesher: "blockmesh-cgrid" },
      solver: { ...envelope.request.solver }, urans_mesh: undefined, urans_precalc_mesh: undefined };
    delete ordinary.solver.fast_finite_d_version;
    delete ordinary.solver.fast_rho_tail_version;
    delete ordinary.solver.fast_gas_selector_version;
    if (gas) {
      const altered = JSON.parse(JSON.stringify(report));
      altered.result.polars[0].attempts[0].fast_gas_selector_hold_guard.selected = selected==="stock" ? "segmented" : "stock";
      expect(() => validateProgressiveRemoteReport(altered,envelope)).toThrow(guardError);
    }
    if (gas) for (const key of ["fast_rho_tail_hold_guard","fast_wake_hold_guard"]) {
      const altered = structuredClone(report);
      Object.assign(altered.result!.polars[0].attempts![0],{[key]:null});
      expect(() => validateProgressiveRemoteReport(altered,envelope)).toThrow(/outside/);
    }
    expect(() => assertFastPilotPoint(ordinary, envelope.scope, point, 3)).toThrow(/outside/);
    expect(() => assertFastPilotPoint(ordinary, envelope.scope, source.point, 3)).not.toThrow();
    expect(() => assertFastPilotPoint(envelope.request, { ...envelope.scope, stage: 3 }, point, 3)).toThrow(guardError);
  }
  await deliver(db,envelope,[report],refused);
  if (clipped) {
    // Archived failures cannot settle with a metadata-only receipt.
    expect(await issueProgressiveRemoteDiagnosticReceipts(db,executionId)).toEqual([]);
    expect(await db.execute(sql`SELECT active_seconds FROM progressive_cfd_attempts
      WHERE token=${unit.token}::uuid`)).toEqual([{active_seconds:1}]);
  }
  await expect(assertProgressiveCfdEvidenceJob(db, executionId, executionId, undefined, "unsigned-local"))
    .rejects.toThrow("requires the signed worker report");
  const [solver] = await db.execute(sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
  await db.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${solver.instance_id},
    request_payload=${JSON.stringify({ solverId,executionContract:"progressive-cfd-v1" })}::jsonb WHERE id=${promiseId}::uuid`);
  const [source] = progressiveReportedPointSources(result);
  const delivery = {
    solverId,promiseId,aoaDeg:unit.alpha,engineJobId:executionId,engineCaseSlug:point.case_slug!,
    remoteResultId:randomUUID(),remoteResultAttemptId:randomUUID(),
    progressiveEvidence:{ sequence:1,reportContentSignature:validateProgressiveRemoteReport(report,envelope).contentSignature,
      pointContentSignature:source.contentSignature },
  };
  await withProgressiveSyncApi(db,async app => {
    const push = () => app.inject({ method:"POST",url:"/api/sync/v1/polars",
      headers:{ "x-xfoilfoam-solver-token":`isolated-targeted-diagnostic-recovery-${solverId}` },
      payload:{ promiseId,sourceInstanceId:solver.instance_id,fieldColorScales:[],results:[{
        aoaDeg:unit.alpha,engineJobId:executionId,engineCaseSlug:point.case_slug,remoteResultId:delivery.remoteResultId,
        remoteResultAttemptId:delivery.remoteResultAttemptId,status:clipped ? "failed" : "done",
        source:clipped ? "queued" : "solved",stalled:!hold,unsteady:false,
        converged:hold,firstOrderFallback:false,fieldExtents:[],evidenceArtifacts:[],media:[],
        progressiveEvidence:delivery.progressiveEvidence,
      }] } });
    const response = await push();
    expect(response.statusCode,response.body).toBe(200);
    const [receipt] = response.json().progressiveEvidenceReceipts;
    if (hold || clipped) {
      const replay = await push();
      expect(replay.statusCode, replay.body).toBe(200);
      expect(replay.json().progressiveEvidenceReceipts).toEqual([receipt]);
    }
    expect(await settleProgressiveRemoteJob(db,executionId)).toMatchObject({ kind:"waiting", reason:"archives" });
    const classify = () => classifyRetainedProgressiveEvidence(db,{ jobIds:[executionId] });
    expect(await classify()).toBe(0);
    const registration = archive(db,{ ...delivery,resultAttemptId:receipt.resultAttemptId }, fixture);
    if (mismatch) await expect(registration).rejects.toThrow("differs from the verified archive members");
    else await registration;
    const [bound] = await db.execute(sql`
      SELECT upload.id, archive.id AS archive_id FROM sync_brokered_evidence_uploads upload
      JOIN solver_evidence_archives archive ON archive.source_artifact_id=upload.canonical_artifact_id
        AND archive.result_attempt_id=upload.canonical_result_attempt_id AND archive.state='current'
      WHERE upload.canonical_result_attempt_id=${receipt.resultAttemptId}::uuid AND upload.state='bound'`);
    const replay = readProgressiveEvidenceCustodyReceipt(db, structuredClone(delivery), String(bound.id));
    if (mismatch) await expect(replay).rejects.toThrow("differs from the verified archive members");
    else {
      expect(await replay).toMatchObject({
        source:delivery, canonical:{ archiveId:bound.archive_id,resultAttemptId:receipt.resultAttemptId },
        remote:{ manifestSha256:fixture.artifacts[0].sha256,manifestByteSize:fixture.manifest.byteLength },
      });
      await expect(readProgressiveEvidenceCustodyReceipt(db, delivery, randomUUID()))
        .rejects.toThrow("requires a complete registered archive");
    }
    if (options.afterArchive) {
      await options.afterArchive(db,{...delivery,resultAttemptId:receipt.resultAttemptId});
      return;
    }
    expect(await classify()).toBe(hold && !mismatch ? 1 : 0);
    expect(await db.execute(sql`
      SELECT classification.state FROM result_classifications classification
      WHERE classification.result_attempt_id=${receipt.resultAttemptId}::uuid AND classification.state='accepted'
    `)).toEqual(hold && !mismatch && scenario !== "wrong-order" ? [{ state:"accepted" }] : []);
    if (scenario === "wrong-order") {
      expect(await db.execute(sql`SELECT state, reasons FROM result_classifications
        WHERE result_attempt_id=${receipt.resultAttemptId}::uuid`)).toMatchObject([
          {state:"rejected", reasons:expect.arrayContaining(["rans-momentum-scheme-mismatch"])},
        ]);
    }
  });
  if (options.afterArchive) return;
  if (mismatch) {
    await expect(settleProgressiveRemoteJob(db,executionId)).rejects.toThrow("differs from the verified archive members");
    expect(await db.execute(sql`SELECT raw.id FROM result_attempts raw JOIN results cell
      ON cell.current_result_attempt_id=raw.id WHERE raw.sim_job_id=${executionId}::uuid`)).toEqual([]);
    return;
  }
  const settled = await settleProgressiveRemoteJob(db,executionId);
  if (scenario === "wrong-order") {
    expect(settled).toMatchObject({kind:"settled",counts:{complete:0,retry:0,gaps:1,cancelled:0,waiting:0}});
    expect(await db.execute(sql`SELECT raw.converged,raw.valid_for_polar,attempt.active_seconds,
        cell.current_result_attempt_id IS NOT DISTINCT FROM raw.id AS published
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=attempt.token
      JOIN result_attempts raw ON raw.id=evidence.result_attempt_id JOIN results cell ON cell.id=raw.result_id
      WHERE attempt.token=${unit.token}::uuid`)).toEqual([
        {converged:true,valid_for_polar:true,active_seconds:1,published:false},
      ]);
    return;
  }
  if (!hold) {
    if (clipped) {
      if (compact) {
        expect(settled).toMatchObject({kind:"settled",counts:{complete:0,retry:0,gaps:1,cancelled:0,waiting:0}});
        expect(await db.execute(sql`SELECT fit.state FROM progressive_polar_fit_work fit
          JOIN neuralfoil_predictions prediction ON prediction.id=fit.prediction_id
          WHERE prediction.target_id=${envelope.scope.targetId} AND prediction.epoch_id=${envelope.scope.epochId}::uuid
          ORDER BY prediction.created_at DESC,prediction.id DESC LIMIT 1`)).toEqual([{state:"pending"}]);
      }
      if (finite || envelope.request.solver?.fast_rho_tail_version)
        await verifyStoppedTail(db,envelope);
      expect(await db.execute(sql`SELECT raw.cl,raw.cd,raw.cm,raw.error,
        raw.evidence_payload->'quality_warnings' AS warnings,
        raw.evidence_payload->>'failure_disposition' AS disposition,attempt.active_seconds,
        ${fastRansCreditSql()} AS credited FROM progressive_cfd_units unit
        JOIN progressive_work work ON work.id=unit.work_id JOIN progressive_generations generation ON generation.id=work.generation_id
        JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
        JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=attempt.token
        JOIN result_attempts raw ON raw.id=evidence.result_attempt_id
        WHERE attempt.token=${unit.token}::uuid`)).toEqual([{cl:null,cd:null,cm:null,error:point.error,
          warnings:point.quality_warnings,disposition:"hard_solver",active_seconds:1,credited:false}]);
    }
    expect(await db.execute(sql`SELECT raw.converged,raw.valid_for_polar,coalesce(classification.state='accepted',false) AS accepted,
      attempt.outcome='complete' AS complete,cell.current_result_attempt_id IS NOT DISTINCT FROM raw.id AS published
      FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=attempt.token
      JOIN result_attempts raw ON raw.id=evidence.result_attempt_id
      JOIN results cell ON cell.id=raw.result_id
      LEFT JOIN result_classifications classification ON classification.result_attempt_id=raw.id
      WHERE attempt.token=${unit.token}::uuid`)).toEqual([{
        converged:false,valid_for_polar:false,accepted:false,complete:false,published:false,
      }]);
    return;
  }
  expect(settled, JSON.stringify(settled)).toMatchObject({ kind:"settled", counts:{ complete:1 } });
  // Shadow one payload or generation in this read. Retain the real accepted
  // classification, signed receipt, current archive and immutable claim. Even
  // changing a guard AND its reported log together cannot move archive custody.
  const lookup = sql`
    SELECT ${fastRansCreditSql()} AS credited FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id WHERE unit.id=${unit.unitId}::uuid`;
  const witness = (change: ReturnType<typeof sql>, drift = false) => sql`
    WITH ${history ? sql`` : sql`result_attempts AS MATERIALIZED (
      SELECT shadow.* FROM public.result_attempts r
      CROSS JOIN LATERAL jsonb_populate_record(r, jsonb_build_object('evidence_payload',${change})) shadow
      WHERE r.sim_job_id=${executionId}::uuid
    ),`} sync_brokered_evidence_uploads AS MATERIALIZED (
      SELECT shadow.* FROM public.sync_brokered_evidence_uploads u
      CROSS JOIN LATERAL jsonb_populate_record(u, jsonb_build_object('generation',CASE WHEN ${drift}
        THEN '9007199254740993124' ELSE u.generation END)) shadow
      WHERE u.engine_job_id=${executionId}
    )
    ${lookup}
  `;
  // The repeated one-row corruptions use the production FAST witness planner
  // settings. The savepoint restores all settings before any further work.
  // Expanding (jsonb_populate_record(...)).* would also rebuild the entire
  // signed payload once per column instead of once per affected record.
  const witnessStart = performance.now();
  await rollback(db, "restore pilot corruption planner settings", async tx => {
    await tx.execute(sql`SET LOCAL jit=off`);
    await tx.execute(sql`SET LOCAL join_collapse_limit=1`);
    await tx.execute(sql`SET LOCAL from_collapse_limit=1`);
    const credit = async (change: ReturnType<typeof sql>, drift = false) =>
      (await tx.execute(witness(change, drift)))[0].credited;
    // Historical receipts are checked against the real, unshadowed operator tables.
    expect(history ? (await tx.execute(lookup))[0].credited : await credit(sql`r.evidence_payload`)).toBe(true);
    expect(await credit(sql`r.evidence_payload`, true)).toBe(false);
    // Every history receipt must earn credit and reject a different generation.
    // Run the full corruption matrix in the individual family and V4 journeys.
    if (!history) {
      expect(await credit(sql`r.evidence_payload-${guard}::text`)).toBe(false);
      expect(await credit(sql`jsonb_set(r.evidence_payload,ARRAY[${guard}::text,'k_bound_iterations'],'1')`)).toBe(false);
      if (rho) expect(await credit(sql`jsonb_set(r.evidence_payload,
        ARRAY[${guard}::text,'pressure_limited_iterations'],'1')`)).toBe(false);
      if (rho) {
        for (const suffix of finite ? ["/"+FINITE_D_STARTUP,"/fast_finite_d/0/U","/fast_finite_d/0/phi","/fvSolution"] : ["/U.potential","/U.applied","/original/0/T","/log.potentialFoam",projectionDecision]) {
          const index = fixture.artifacts.findIndex(a => a.path.endsWith(suffix));
          expect(index).toBeGreaterThan(0);
          expect(await credit(sql`r.evidence_payload #- ARRAY['evidence_artifacts',${String(index)}::text]`)).toBe(false);
          expect(await credit(sql`jsonb_set(r.evidence_payload,ARRAY['evidence_artifacts',${String(index)}::text,'sha256'],
            to_jsonb(repeat('2',64)))`)).toBe(false);
        }
      }
      if (compact) {
        for (const [field,path] of Object.entries(compactPins)) {
          const index = fixture.artifacts.indexOf(pin(path));
          expect(index).toBeGreaterThan(0);
          expect(await credit(sql`jsonb_set(jsonb_set(r.evidence_payload,ARRAY[${guard}::text,${field}::text],
            to_jsonb(repeat('3',64))),ARRAY['evidence_artifacts',${String(index)}::text,'sha256'],to_jsonb(repeat('3',64)))`))
            .toBe(false);
        }
        for (const key of ["max_local_mach","sonic_cells","version"])
          expect(await credit(sql`jsonb_set(r.evidence_payload,ARRAY[${guard}::text,${key}::text],
            to_jsonb(${finite && key==="version" ? 2 : 1}::int))`)).toBe(false);
      }
      if (v2) {
        for (const member of [fixture.stockDecision!,fixture.selectedGate!]) {
          const field = member===fixture.stockDecision ? "stock_decision_sha256" : "selected_gate_sha256";
          const index = fixture.artifacts.findIndex(a=>a.path==="a0/evidence/"+member.path);
          expect(index).toBeGreaterThan(0);
          expect(await credit(sql`jsonb_set(jsonb_set(r.evidence_payload,ARRAY[${guard}::text,${field}::text],
            to_jsonb(repeat('3',64))),ARRAY['evidence_artifacts',${String(index)}::text,'sha256'],to_jsonb(repeat('3',64)))`))
            .toBe(false);
        }
        expect(await credit(sql`jsonb_set(r.evidence_payload,'{fast_gas_selector_hold_guard,version}','1')`)).toBe(false);
        expect(await credit(sql`jsonb_set(r.evidence_payload,'{fast_gas_selector_hold_guard,trigger}',to_jsonb('bad'::text))`)).toBe(false);
      }
      if (gas) {
        expect(await credit(sql`jsonb_set(r.evidence_payload,'{fast_gas_selector_hold_guard,selected}',to_jsonb('other'::text))`))
          .toBe(false);
        expect(await credit(sql`jsonb_set(jsonb_set(r.evidence_payload,'{fast_gas_selector_hold_guard,selection_sha256}',
          to_jsonb(repeat('1',64))),'{evidence_artifacts,-1,sha256}',to_jsonb(repeat('1',64)))`)).toBe(false);
      }
      expect(await credit(sql`jsonb_set(r.evidence_payload,'{rans_hold_certificate,start_iteration}','800')`)).toBe(false);
      expect(await credit(sql`jsonb_set(jsonb_set(r.evidence_payload,ARRAY[${guard}::text,'log_sha256'],to_jsonb(repeat('1',64))),
        '{evidence_artifacts,1,sha256}',to_jsonb(repeat('1',64)))`)).toBe(false);
    }
  });
  if (compact) console.info("Compact FAST credit checks", { elapsedMs: Math.round(performance.now()-witnessStart) });
  expect(await db.execute(sql`
    SELECT raw.method_key, raw.valid_for_polar, classification.state, receipt.storage_only,
      raw.solver_implementation_id=job.solver_implementation_id AS implementation,
      raw.evidence_payload->>'mesh_recovery_version' AS recovery,
      raw.evidence_payload->>'method_key' AS signed_method, raw.evidence_payload->>'fidelity' AS fidelity,
      cell.current_result_attempt_id=raw.id AS published
    FROM progressive_cfd_evidence evidence JOIN result_attempts raw ON raw.id=evidence.result_attempt_id
    JOIN progressive_remote_evidence_receipts receipt ON receipt.result_attempt_id=raw.id
    JOIN sim_jobs job ON job.id=raw.sim_job_id JOIN results cell ON cell.id=raw.result_id
    LEFT JOIN result_classifications classification ON classification.result_attempt_id=raw.id
    WHERE evidence.attempt_token=${unit.token}::uuid AND job.id=${executionId}::uuid`)).toEqual([{
    method_key:"openfoam.rans",valid_for_polar:true,state:"accepted",storage_only:false,implementation:true,
    recovery:"3",signed_method:"openfoam.rans",fidelity:"rans",published:true,
  }]);
}

// Run inside the pilot journey's real rollback boundary. Use the same
// admission, promise, dispatch and start code as the registered fleet.
// Run the worker half against a rollback-only copy of this fixture's settings.
// The hub's own jobs are not jobs in the worker's namespace.
const pilotHub = "https://isolated-pilot.invalid/api/sync/v1";
async function pilotWorker(db: DB, solverId: string, token: string, run: (tx: DB) => Promise<void>) {
  const prior = process.env;
  try {
    process.env = {...prior, AIRFOILFOAM_DEPLOYMENT_ROLE:"remote-solver",
      ENGINE_CONTROL_PLANE_TOKEN:"isolated-fixture-control-plane-token-only",
      AIRFOILFOAM_EVIDENCE_BUCKET:"",AIRFOILFOAM_EVIDENCE_REMOTE_ONLY:"false"};
    await rollback(db,"isolated pilot worker", async tx => {
      await tx.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${solverId}::uuid,
        remote_solver_enabled=true,remote_solver_transfer_paused=false,remote_solver_cpu_budget=8,
        remote_solver_auth_token=${token},upstream_base_url=${pilotHub} WHERE id=1`);
      await tx.execute(sql`UPDATE sweeper_state SET enabled=false,cpu_slots=8,max_concurrent_jobs=8 WHERE id=1`);
      await run(tx);
    });
  } finally { process.env = prior; }
}

// Recreate the historical worker shape in the rollback-only mirror. The
// assignment, authorization and stopped report all come from a settled pilot.
// Shadow hub attempts so only the worker intent and stop can release CPU.
async function stageCancelledMirror(tx: DB, envelope: Envelope) {
  const id = envelope.scope.executionId;
  await tx.execute(sql`CREATE TEMP TABLE progressive_cfd_attempts (LIKE public.progressive_cfd_attempts) ON COMMIT DROP;
    CREATE TEMP TABLE progressive_worker_submission_intents (LIKE public.progressive_worker_submission_intents INCLUDING DEFAULTS) ON COMMIT DROP;
    CREATE TEMP TABLE progressive_worker_reports (LIKE public.progressive_worker_reports INCLUDING DEFAULTS INCLUDING GENERATED) ON COMMIT DROP`);
  await tx.execute(sql`INSERT INTO pg_temp.sim_jobs SELECT * FROM public.sim_jobs
    WHERE id=${id}::uuid AND status='done' AND "ingestedAt" IS NOT NULL AND "finishedAt" IS NOT NULL`);
  await tx.execute(sql`INSERT INTO pg_temp.sync_sweep_promises SELECT * FROM public.sync_sweep_promises
    WHERE id=${envelope.promiseId}::uuid AND registered_solver_id=${envelope.solverId}::uuid AND status<>'active'`);
  await tx.execute(sql`UPDATE pg_temp.sync_sweep_promises SET source_base_url=${pilotHub},status='cancelled'`);
  await tx.execute(sql`INSERT INTO pg_temp.progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
    SELECT id,${randomUUID()}::uuid,${envelope.contentSignature},request_payload->'remoteStartAuthorization'
    FROM pg_temp.sim_jobs WHERE request_payload#>>'{remoteStartAuthorization,contentSignature}'=${envelope.contentSignature}`);
  const reports = await tx.execute(sql`INSERT INTO pg_temp.progressive_worker_reports
      (sim_job_id,sequence,content_signature,report,result_payload_hash,acknowledged_at)
    SELECT r.sim_job_id,r.sequence,r.content_signature,r.report,r.result_payload_hash,r.received_at
    FROM progressive_remote_reports r JOIN pg_temp.progressive_worker_submission_intents i ON i.sim_job_id=r.sim_job_id
    WHERE r.report->>'assignmentSignature'=i.assignment_signature RETURNING stopped_engine_job_id`);
  expect(reports).toEqual([{stopped_engine_job_id:id}]);
  await tx.execute(sql`UPDATE pg_temp.sim_jobs SET status='ingesting',ingest_lease_previous_status='cancelled',
    ingest_lease_token=${randomUUID()},ingest_lease_claimed_at=clock_timestamp(),
    ingest_lease_expires_at=clock_timestamp()+interval '1 minute',request_payload=${JSON.stringify({
      remoteSolver:true,syncPromiseId:envelope.promiseId,upstreamBaseUrl:pilotHub,
      engineRequest:envelope.request,remoteProgressiveExecution:envelope,
    })}::jsonb`);
}

// Under the steady FAST policy both original and compact rho tails retain
// their failure diagnosis without issuing a new transient recovery plan.
async function verifyStoppedTail(db: DB, envelope: Envelope) {
  const {fastPassAllowsUnitSql,fastPassFrontierSql} = await import("../src/progressive-fast-pass-admission");
  const {progressiveFastBindingSql,progressiveFastPassPolicySql} = await import("../src/progressive-execution-policy");
  const {scope} = envelope;
  // The actual ordinary selector must also refuse this work when asked
  // specifically for physical-time recovery.
  expect(await claim(db,envelope,true,false)).toEqual([]);
  const [closed] = await db.execute(sql`
    WITH ${fastPassFrontierSql(scope.epochId)}
    SELECT unit.attempts, unit.state, unit.error, unit.lease_token,
      (work.stage=2 AND ${progressiveFastPassPolicySql()}) AS steady_fast,
      EXISTS (SELECT FROM progressive_cfd_recovery_plans r
        JOIN progressive_cfd_recovery_claims claim ON claim.recovery_plan_id=r.id WHERE r.unit_id=unit.id) AS claimed,
      ${fastPassAllowsUnitSql()} AS nominated, ${progressiveFastBindingSql(sql`false`)} AS permits_transient,
      (SELECT count(*)::int FROM progressive_cfd_recovery_plans r
        WHERE r.unit_id=unit.id AND r.parent_attempt_token=attempt.token) AS plans,
      (SELECT count(*)::int FROM progressive_cfd_attempts a WHERE a.unit_id=unit.id) AS issued
    FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
    JOIN progressive_work work ON work.id=unit.work_id JOIN progressive_generations generation ON generation.id=work.generation_id
    WHERE attempt.token=${scope.units[0].token}::uuid AND attempt.sim_job_id=${scope.executionId}::uuid`);
  const error = envelope.request.solver?.fast_finite_d_version === 1
    ? "single-use finite D FAST attempt closed without an accepted hold"
    : envelope.request.solver?.fast_rho_tail_version === 2
      ? "single-use compact FAST attempt closed without an accepted hold"
      : "stored RANS diagnosis; steady FAST excludes URANS recovery";
  expect(closed).toMatchObject({
    steady_fast:true, state:"gap", error,
    attempts:1, issued:1, lease_token:null, plans:0, claimed:false, nominated:false, permits_transient:false,
  });
}

async function pilotWorkerObservation(db: DB, solverId: string, token: string,
  family: "wake" | "rho" | "rho-v2" | "finite" | "gas" | "gas-v2" | "mixed", fleet?: {staging?:Envelope}) {
  const {wakeFixture} = await import("../../../apps/sweeper/test/fast-wake-capability-fixture");
  const {refreshProgressiveWorkerCapabilities,recordFastWakeProbeRequest,recordFastRhoTailProbeRequest,
    recordFastFiniteDProbeRequest,recordFastRhoTailV2ProbeRequest,recordFastGasSelectorProbeRequest,recordFastGasSelectorV2ProbeRequest} =
    await import("../../../apps/sweeper/src/progressive-worker-capabilities");
  const {sendRemoteSolverFleetHeartbeat} = await import("../../../apps/sweeper/src/remote-solver");
  const {health,inventory,workers} = wakeFixture();
  const finite = family==="finite";
  const compact = family==="rho-v2";
  const v2 = family==="gas-v2";
  const selector = family==="gas" || v2;
  const gateway = {
    ...(finite ? {fast_finite_d_version:1} : {fast_gas_projection_version:1}),
    ...(compact ? {fast_rho_tail_v2_version:2} : {}),
    ...(fleet || !selector ? {fast_rho_tail_version:1} : {}),
    ...(fleet || selector ? {fast_gas_selector_version:1} : {}),
    ...(fleet || v2 ? {fast_gas_selector_v2_version:2} : {}),
  };
  const engine = {
    healthDetails: async () => ({...health,urans_recovery_version:14,...gateway,
      ...(compact || finite ? {build_id:"isolated-reported-evidence"} : {})}),
    capabilities: async () => ({...inventory,...gateway}),
    fastWakeWorkers: async () => workers,
    fastRhoTailWorkers: async () => ({...workers,fast_rho_tail_version:1,fast_gas_projection_version:1}),
    fastFiniteDWorkers: async () => ({...workers,...gateway}),
    fastRhoTailV2Workers: async () => ({...workers,...gateway}),
    fastGasSelectorV2Workers: async () => ({...workers,...gateway}),
    fastGasSelectorWorkers: async () => ({...workers,fast_gas_selector_version:1,fast_gas_projection_version:1}),
  } as unknown as import("../../engine-client/src").EngineClient;
  const samples: Array<{health:{sampledAt:string};metadata:{fastPilotDrainedAt?:string|null;
    progressiveExecution:Record<string,unknown>;progressiveExecutionObservedAt:string}}> = [];
  await pilotWorker(db,solverId,token,async tx => {
    // pilotWorker restores the environment after this isolated heartbeat.
    // The control process and the numerical gateway have different builds.
    if (finite) process.env.AIRFOILFOAM_BUILD_ID="isolated-d-controller";
    if (compact) process.env.AIRFOILFOAM_BUILD_ID="isolated-compact-controller";
    await tx.execute(sql`CREATE TEMP TABLE sim_jobs (LIKE public.sim_jobs) ON COMMIT DROP;
      CREATE TEMP TABLE sync_sweep_promises (LIKE public.sync_sweep_promises) ON COMMIT DROP`);
    if (fleet) {
      await tx.execute(sql`UPDATE sync_api_settings SET remote_solver_cpu_budget=96 WHERE id=1`);
      await tx.execute(sql`UPDATE sweeper_state SET cpu_slots=96,max_concurrent_jobs=96 WHERE id=1`);
    }
    const probe = finite ? recordFastFiniteDProbeRequest : compact ? recordFastRhoTailV2ProbeRequest : v2 ? recordFastGasSelectorV2ProbeRequest : selector ? recordFastGasSelectorProbeRequest
      : family==="wake" ? recordFastWakeProbeRequest : recordFastRhoTailProbeRequest;
    const header = finite ? "x-xfoilfoam-fast-finite-d-probe" : compact ? "x-xfoilfoam-fast-rho-tail-v2-probe" : v2 ? "x-xfoilfoam-fast-gas-selector-v2-probe" : selector ? "x-xfoilfoam-fast-gas-selector-probe"
      : family==="wake" ? "x-xfoilfoam-fast-wake-probe" : "x-xfoilfoam-fast-rho-tail-probe";
    probe(tx,solverId,true);
    if (family==="mixed") recordFastWakeProbeRequest(tx,solverId,true);
    await refreshProgressiveWorkerCapabilities(tx,engine,solverId);
    const http = vi.spyOn(globalThis,"fetch").mockImplementation(async (url, init) => {
      expect(String(url)).toBe(`${pilotHub}/solvers/${solverId}/heartbeat`);
      expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
      samples.push(JSON.parse(String(init?.body)));
      return Response.json({}, {headers:{[header]:compact || v2 ? "2" : "1",
        ...(family==="mixed" ? {"x-xfoilfoam-fast-wake-probe":"1"} : {})}});
    });
    try {
      await tx.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      await sendRemoteSolverFleetHeartbeat(tx);
      await tx.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
      await sendRemoteSolverFleetHeartbeat(tx);
      if (fleet?.staging) {
        await stageCancelledMirror(tx,fleet.staging);
        await sendRemoteSolverFleetHeartbeat(tx);
      }
      // A missed demand header clears the serving-pool proof on the worker.
      probe(tx,solverId,false);
      if (family==="mixed") recordFastWakeProbeRequest(tx,solverId,false);
      await sendRemoteSolverFleetHeartbeat(tx);
    } finally { http.mockRestore(); }
  });
  expect(samples).toHaveLength(fleet?.staging ? 4 : 3);
  expect(samples.at(-1)!.metadata).not.toHaveProperty("fastPilotDrainedAt");
  if (finite) {
    expect(samples.at(-1)!.metadata.progressiveExecution).not.toHaveProperty("fastFiniteDVersion");
    for (const {metadata} of samples.slice(0,-1)) {
      expect(metadata.progressiveExecution).toMatchObject({fastFiniteDGatewayVersion:1,
        fastFiniteDVersion:1,fastFiniteDEngineBuild:"isolated-reported-evidence"});
      expect(metadata.progressiveExecution).not.toHaveProperty("fastGasProjectionVersion");
    }
  }
  if (compact) {
    expect(samples.at(-1)!.metadata.progressiveExecution).not.toHaveProperty("fastRhoTailV2Version");
    for (const {metadata} of samples.slice(0,-1)) {
      expect(metadata.progressiveExecution).toMatchObject({fastRhoTailGatewayVersion:1,
        fastRhoTailV2GatewayVersion:2,fastRhoTailV2Version:2,fastGasProjectionVersion:1,
        fastRhoRolloutVersion:1,fastRhoRolloutEngineBuild:"isolated-reported-evidence"});
      expect(metadata.progressiveExecution).not.toHaveProperty("fastRhoTailVersion");
    }
  }
  if (fleet?.staging) expect(samples[2]).toMatchObject({status:"solving",activePromiseCount:1,
    health:{execution:{reservedCpuSlots:0,activeJobs:1}},metadata:{fastPilotDrainedAt:null}});
  expect(samples[0].metadata.fastPilotDrainedAt).toBeNull();
  expect(samples[1].metadata.fastPilotDrainedAt).toBe(samples[1].health.sampledAt);
  return samples;
}

// Run an actual ordinary controller tick on the assignment and start decision
// just produced by the HUB. Only the worker mirror is rolled back. No solver
// process or network endpoint is used by this fixture.
async function verifyOrdinaryCompactResume(db:DB,envelope:Envelope,token:string,startBody:string) {
  const {admitRemoteSolverTick,reconcileRemoteSolverTick} = await import("../../../apps/sweeper/src/remote-solver");
  const {mirrorProgressiveRemoteJob} = await import("../../../apps/sweeper/src/progressive-remote-jobs");
  const {submitProgressiveRemoteJob} = await import("../../../apps/sweeper/src/progressive-remote-submission");
  const {recordFastRhoTailV2ProbeRequest} = await import("../../../apps/sweeper/src/progressive-worker-capabilities");
  const {availableDisk} = await import("../../../apps/sweeper/test/admission-disk-fixture");
  const {wakeFixture} = await import("../../../apps/sweeper/test/fast-wake-capability-fixture");
  const {EngineClient} = await import("../../engine-client/src");
  const {solverId,promiseId,scope:{executionId:id},contentSignature} = envelope;
  const {engineBuild} = envelope.fastRhoRollout!;
  type Fence = import("../../../apps/sweeper/src/remote-solver").RemoteAdmissionFence;
  await pilotWorker(db,solverId,token,async tx=>{
    process.env.AIRFOILFOAM_BUILD_ID="isolated-compact-controller";
    await tx.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    await tx.execute(sql`UPDATE sync_api_settings SET remote_solver_cpu_budget=1 WHERE id=1`);
    // The HUB reserves CPU at dispatch. On a worker the matching pending job
    // first consumes its slot at intent. Isolate those two namespaces even
    // though this journey uses one PostgreSQL connection for both sides.
    await tx.execute(sql`CREATE TEMP TABLE progressive_cfd_attempts (LIKE public.progressive_cfd_attempts) ON COMMIT DROP;
      CREATE TEMP TABLE sim_jobs (LIKE public.sim_jobs INCLUDING DEFAULTS) ON COMMIT DROP`);
    await tx.execute(sql`UPDATE sync_sweep_promises SET source_base_url=${pilotHub},"lastHeartbeatAt"=clock_timestamp(),
      request_payload=coalesce(request_payload,'{}'::jsonb)||'{"remoteSolver":true}'::jsonb
      WHERE id=${promiseId}::uuid`);
    const mirror = () => mirrorProgressiveRemoteJob(tx,{envelope,assignment:{solverId,promiseId,executionId:id,contentSignature}});
    expect(await mirror()).toEqual({jobId:id,request:envelope.request,replayed:false});
    expect(await mirror()).toEqual({jobId:id,request:envelope.request,replayed:true});
    const engine = new EngineClient("http://isolated.invalid",{controlPlaneToken:"isolated-fixture-control-plane-token-only"});
    vi.spyOn(engine,"maintenanceDisk").mockImplementation(availableDisk);
    const {health,inventory,workers} = wakeFixture();
    const caps = {fast_rho_tail_version:1,fast_rho_tail_v2_version:2,fast_gas_projection_version:1};
    let gateway = engineBuild;
    let pause = false;
    const starts = vi.fn(async (init?:RequestInit)=>{
      expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
      expect(JSON.parse(String(init?.body))).toEqual({contentSignature});
      if (pause) await tx.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
      return new Response(startBody,{status:200,headers:{"content-type":"application/json"}});
    });
    const post = vi.fn((init?:RequestInit)=>{
      expect(JSON.parse(String(init?.body))).toEqual(envelope.request);
      return Response.json({job_id:id,state:"pending",total_cases:1,completed_cases:0,
        requested_engine:envelope.request.expected_engine,requested_execution_pool:envelope.request.expected_execution_pool});
    });
    const workerProbe = vi.fn(()=>Response.json({...workers,...caps}));
    const heartbeat = vi.fn((init?:RequestInit)=>Response.json({},{headers:{
      "x-xfoilfoam-fast-pilot-fence":"ordinary","x-xfoilfoam-fast-rho-tail-v2-probe":"2"}}));
    const unexpected:string[]=[];
    const http = vi.spyOn(globalThis,"fetch").mockImplementation(async (url,init)=>{
      const path=String(url);
      if (path==="http://isolated.invalid/health") return Response.json({...health,...caps,build_id:gateway});
      if (path==="http://isolated.invalid/capabilities") return Response.json({...inventory,...caps});
      if (path==="http://isolated.invalid/capabilities/fast-rho-tail-workers?version=2") return workerProbe();
      if (path==="http://isolated.invalid/polars") return post(init);
      if (path===`${pilotHub}/progressive-executions/${id}/start`) return starts(init);
      if (path===`${pilotHub}/solvers/${solverId}/heartbeat`) return heartbeat(init);
      if (path.startsWith(`${pilotHub}/progressive-executions?`))
        return Response.json({items:[],cycleStartedAt:new Date().toISOString(),nextCursor:null,nextCreatedAt:null});
      if (path===`${pilotHub}/sweeps/claim`) return Response.json({promise:null});
      unexpected.push(path);
      throw Error("Unexpected isolated controller request");
    });
    const pulse=async()=>{
      const fence:Fence={};
      heartbeat.mockClear();
      const ready = await reconcileRemoteSolverTick(tx,engine,fence);
      expect(unexpected).toEqual([]);
      expect(heartbeat).toHaveBeenCalledOnce();
      const [init]=heartbeat.mock.calls[0];
      expect(new Headers(init?.headers).get("x-xfoilfoam-fast-pilot-fence")).toBe("3");
      expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(token);
      const body=JSON.parse(String(init?.body));
      expect(body.health.execution).toMatchObject({activeJobs:1,reservedCpuSlots:0,activeAoaCount:1});
      expect(body.metadata.progressiveExecution).toMatchObject({
        fastRhoRolloutVersion:1,fastRhoRolloutEngineBuild:engineBuild,fastRhoTailV2Version:2,fastGasProjectionVersion:1});
      expect(fence.observed).toEqual({solverId,pilotWindowId:null});
      expect(ready).toBe(true);
      return fence;
    };
    const tick=(fence:Fence)=>admitRemoteSolverTick(tx,engine,{kind:"allow",meshRecoveryVersion:3,uransRecoveryVersion:14,fence});
    const intent=()=>tx.execute(sql`SELECT assignment_signature,"authorization" FROM progressive_worker_submission_intents
      WHERE sim_job_id=${id}::uuid`);
    try {
      recordFastRhoTailV2ProbeRequest(tx,solverId,true);
      const fence=await pulse();
      expect(await submitProgressiveRemoteJob(tx,engine,id)).toMatchObject({kind:"waiting"});
      expect(await submitProgressiveRemoteJob(tx,engine,id,fetch,randomUUID())).toMatchObject({kind:"waiting"});
      expect(await tick({observed:{solverId,pilotWindowId:null}})).toBe(false);
      expect(starts).not.toHaveBeenCalled();
      expect(workerProbe).toHaveBeenCalledOnce();
      gateway="wrong-compact-build";
      expect(await tick(fence)).toBe(false);
      expect(workerProbe).toHaveBeenCalledTimes(2);
      expect(starts).not.toHaveBeenCalled();
      gateway=engineBuild;
      expect(await tick(fence)).toBe(false);
      const stale=await pulse();
      const monotonic=performance.now.bind(performance);
      const clock=vi.spyOn(performance,"now").mockImplementation(()=>monotonic()+61_000);
      try { expect(await tick(stale)).toBe(false); }
      finally { clock.mockRestore(); }
      const rotated=await pulse();
      await tx.execute(sql`UPDATE sync_api_settings SET remote_solver_auth_token=${token+"-rotated"} WHERE id=1`);
      expect(await tick(rotated)).toBe(false);
      await tx.execute(sql`UPDATE sync_api_settings SET remote_solver_auth_token=${token} WHERE id=1`);
      expect(workerProbe).toHaveBeenCalledTimes(2);
      expect(starts).not.toHaveBeenCalled();
      pause=true;
      expect(await tick(await pulse())).toBe(false);
      expect(starts).toHaveBeenCalledOnce();
      expect(await intent()).toEqual([]);
      expect(post).not.toHaveBeenCalled();
      pause=false;
      await tx.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      expect(await tick(await pulse())).toBe(true);
      expect(await intent()).toEqual([{assignment_signature:contentSignature,authorization:JSON.parse(startBody).decision}]);
      expect(await tx.execute(sql`SELECT status,engine_job_id FROM sim_jobs WHERE id=${id}::uuid`))
        .toEqual([{status:"submitted",engine_job_id:id}]);
      expect(await submitProgressiveRemoteJob(tx,engine,id)).toMatchObject({kind:"observe"});
      expect(post).toHaveBeenCalledOnce();
      expect(starts).toHaveBeenCalledTimes(2);
      expect(unexpected).toEqual([]);
    } finally { http.mockRestore(); }
  });
}

async function verifyPilotResume(db:DB,envelope:Envelope,token:string,windowId:string,startBody:string) {
  const {submitProgressiveRemoteJob} = await import("../../../apps/sweeper/src/progressive-remote-submission");
  const {admitRemoteSolverTick} = await import("../../../apps/sweeper/src/remote-solver");
  const id = envelope.scope.executionId;
  await pilotWorker(db,envelope.solverId,token,async tx=>{
    await tx.execute(sql`UPDATE sync_sweep_promises SET source_base_url=${pilotHub}
      WHERE id=${envelope.promiseId}::uuid`);
    await tx.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify({
      remoteSolver:true,syncPromiseId:envelope.promiseId,upstreamBaseUrl:pilotHub,
      engineRequest:envelope.request,remoteProgressiveExecution:envelope,
    })}::jsonb WHERE id=${id}::uuid`);
    const native = vi.fn(async () => ({
      job_id:id,state:"pending",total_cases:1,completed_cases:0,
      requested_engine:envelope.request.expected_engine,requested_execution_pool:envelope.request.expected_execution_pool,
    }));
    const prepare = vi.fn(async () => native);
    const gas = envelope.request.solver?.fast_gas_selector_version!=null;
    const engine = {
      ...(envelope.fastFiniteD ? {prepareFastFiniteDSubmission:prepare} : gas ? {prepareFastGasSelectorSubmission:prepare} : isFastWakeRequestV1(envelope.request)
        ? {prepareFastWakeSubmission:prepare} : {prepareFastRhoTailSubmission:prepare}),
      maintenanceDisk: async () => ({total_bytes:2**40,free_bytes:2**39,used_pct:50}),
    } as unknown as import("../../engine-client/src").EngineClient;
    let pauseDuringAuthorization = false;
    const grant = vi.fn(async (url: Parameters<typeof fetch>[0], init?: RequestInit) => {
      expect(String(url)).toBe(`${pilotHub}/progressive-executions/${id}/start`);
      expect(JSON.parse(String(init?.body))).toEqual({contentSignature:envelope.contentSignature,pilotWindowId:windowId});
      if (pauseDuringAuthorization) await tx.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
      return new Response(startBody,{status:200,headers:{"content-type":"application/json"}});
    });
    const submit = () => submitProgressiveRemoteJob(tx,engine,id,grant,windowId);
    expect(await submit()).toMatchObject({kind:"waiting"});
    expect(grant).not.toHaveBeenCalled();
    await tx.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    if (envelope.fastFiniteD || gas || envelope.request.solver?.fast_rho_tail_version===2) {
      expect(await submitProgressiveRemoteJob(tx,engine,id,grant)).toMatchObject({kind:"waiting"});
      expect(prepare).not.toHaveBeenCalled();
      expect(grant).not.toHaveBeenCalled();
    }
    pauseDuringAuthorization=true;
    await submit();
    expect(grant).toHaveBeenCalledOnce();
    if (envelope.fastFiniteD) expect(prepare).toHaveBeenCalledWith(envelope.request,{expectedFiniteDBuild:envelope.fastFiniteD.engineBuild});
    expect(native).not.toHaveBeenCalled();
    expect(await tx.execute(sql`SELECT FROM progressive_worker_submission_intents WHERE sim_job_id=${id}::uuid`)).toHaveLength(0);
    pauseDuringAuthorization=false;
    await tx.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    const observed = {solverId:envelope.solverId,pilotWindowId:windowId};
    const refill = () => admitRemoteSolverTick(tx,engine,{kind:"allow",meshRecoveryVersion:3,
      uransRecoveryVersion:14,fence:{observed}});
    const http = vi.spyOn(globalThis,"fetch").mockImplementation(grant);
    try {
      expect(await refill()).toBe(true);
      expect(await refill()).toBe(false);
      // No legacy claim after exhausting the sole eligible assignment.
      expect(http).toHaveBeenCalledTimes(1);
    } finally { http.mockRestore(); }
    expect(await submit()).toMatchObject({kind:"observe"});
    if (envelope.fastFiniteD) expect(prepare).toHaveBeenLastCalledWith(envelope.request,
      {expectedFiniteDBuild:envelope.fastFiniteD.engineBuild});
    else expect(prepare).toHaveBeenLastCalledWith(envelope.request);
    expect(native).toHaveBeenCalledOnce();
  });
}

async function verifyPilotWithdrawal(db: DB, envelope: Envelope, campaignId: string, postflight: (tx:DB)=>Promise<void>) {
  const {pilotDispatchesClosed} = await import("../src/registered-fast-pilot-drain");
  const {recoverStaleProgressiveRemoteDispatches} = await import("../src/progressive-remote-stale-recovery");
  const id = envelope.scope.executionId;
  const closed = (tx: DB) => pilotDispatchesClosed(tx,envelope.solverId);
  const tail = envelope.request.solver?.fast_rho_tail_version;
  if (tail) await rollback(db,"the other rho pool proof cannot start this exact window",async tx=>{
    const {authorizeProgressiveRemoteStart} = await import("../src/progressive-remote-start");
    const [job] = await tx.execute(sql`SELECT request_payload->>'fastPilotWindowId' AS window_id
      FROM sim_jobs WHERE id=${id}::uuid`);
    expect(job.window_id).toEqual(expect.any(String));
    // Give the registered claimant a real open window and matching pool.
    // Recovery-only demand must not consume this or another nomination.
    expect(await claimProgressiveCfdBatch(tx,{
      owner:`remote-progressive-${envelope.solverId}`,remoteSolverId:envelope.solverId,requireSweeperEnabled:true,
      leaseSeconds:120,solverBudgetVersion:2,allowedSolverFamilies:["rhoPimpleFoam"],
      ...(tail===2 ? {fastRhoTailV2Version:2} : {fastRhoTailVersion:1}),
    })).toEqual([]);
    const other = tail===2 ? {fastRhoTailVersion:1} : {fastRhoTailV2GatewayVersion:2,fastRhoTailV2Version:2};
    await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=jsonb_set(metadata,'{progressiveExecution}',
      ((metadata->'progressiveExecution') - 'fastRhoTailVersion' - 'fastRhoTailV2Version') || ${JSON.stringify(other)}::jsonb)
      WHERE id=${envelope.solverId}::uuid`);
    expect(await authorizeProgressiveRemoteStart(tx,{solverId:envelope.solverId,executionId:id,
      contentSignature:envelope.contentSignature,pilotWindowId:String(job.window_id)})).toMatchObject({kind:"wait"});
    expect(await tx.execute(sql`SELECT id FROM sim_jobs WHERE id=${id}::uuid
      AND request_payload ? 'remoteStartAuthorization'`)).toHaveLength(0);
  });
  await rollback(db,"withdrawn before authorization",async tx=>{
    await tx.execute(sql`UPDATE sync_sweep_promises SET status='expired' WHERE id=${envelope.promiseId}::uuid`);
    await tx.execute(sql`UPDATE sim_jobs SET "updatedAt"=clock_timestamp()-interval '7 hours' WHERE id=${id}::uuid`);
    expect(await closed(tx)).toBe(false);
    expect(await recoverStaleProgressiveRemoteDispatches(tx,{campaignId,expectedJobs:1}))
      .toMatchObject({releasedJobs:[id]});
    expect(await tx.execute(sql`SELECT FROM results WHERE sim_job_id=${id}::uuid
      AND status='queued' AND source='queued' AND engine_job_id IS NULL`)).toHaveLength(1);
    expect(await closed(tx)).toBe(true);
    expect(await tx.execute(sql`SELECT FROM progressive_cfd_execution_stops WHERE sim_job_id=${id}::uuid`)).toHaveLength(0);
    for (const change of [
      sql`UPDATE sim_jobs SET engine_job_id=id::text WHERE id=${id}::uuid`,
      sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${id}::uuid`,
      sql`UPDATE sim_jobs SET request_payload=request_payload||'{"remoteStartAuthorization":null}'::jsonb WHERE id=${id}::uuid`,
      sql`UPDATE progressive_cfd_attempts SET outcome='running',finished_at=NULL WHERE sim_job_id=${id}::uuid`,
      sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE sim_job_id=${id}::uuid`,
      sql`UPDATE progressive_cfd_attempts SET owner='unknown' WHERE sim_job_id=${id}::uuid`,
      sql`UPDATE results SET engine_job_id=${randomUUID()} WHERE sim_job_id=${id}::uuid`,
      sql`UPDATE results SET iterations=1 WHERE sim_job_id=${id}::uuid`,
      sql`UPDATE sync_sweep_promises SET source_instance_id=${randomUUID()} WHERE id=${envelope.promiseId}::uuid`,
      sql`UPDATE sync_sweep_promises SET response_payload=response_payload-'authoritativeLeaseLoss' WHERE id=${envelope.promiseId}::uuid`,
      sql`UPDATE sync_sweep_promise_points SET status='active' WHERE promise_id=${envelope.promiseId}::uuid`,
    ]) await rollback(tx,"incomplete withdrawal",async changed=>{
      await changed.execute(change);
      expect(await closed(changed)).toBe(false);
    });
    await postflight(tx);
  });
}

async function verifyDedicatedFastWindow(db: DB, scope: import("../src/progressive-fast-wake-policy").FastWakePolicyScope,
  digest: string, ...[family, hook]:
    | [family:"wake", refreshPair?: () => Promise<string>]
    | [family:"rho", afterEnd?: (envelope: Envelope, windowId: string) => Promise<void>]
    | [family:"gas" | "gas-v2", verify: (envelope: Envelope) => Promise<void>]) {
  const {previewRegisteredShortWorkOnly, enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly,
    registeredShortWorkOnlyStatus,verifyRegisteredFastPilot} = await import("../src/registered-short-work-only");
  const {REGISTERED_FAST_PILOT,fastPilotDrained} = await import("../src/registered-fast-pilot");
  const {prepareProgressiveRemoteDispatch} = await import("../../../apps/sweeper/src/progressive-remote-admission");
  const {authorizeProgressiveRemoteStart} = await import("../src/progressive-remote-start");
  const {pauseCampaign,resumeCampaign} = await import("../src/campaigns");
  const {OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID} = await import("../src/solver-implementations");
  const {solverId,campaignId} = scope;
  const v2 = family==="gas-v2";
  const selector = family==="gas" || v2;
  const workerKey = v2 ? "fastGasSelectorV2Version" : "fastGasSelectorVersion";
  const reviews = v2 ? {gasV2ReviewSha256:digest} : family==="gas" ? {gasReviewSha256:digest} : family==="wake" ? {wakeReviewSha256:digest} : {rhoReviewSha256:digest};
  const token = `dedicated-fast-pilot-fixture-${solverId}`;
  const priorRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
  try {
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE="hub";
    const until = new Date(Date.now()+600_000);
    const [running,disabled,gatewayOnly] = await pilotWorkerObservation(db,solverId,token,family);
    await db.execute(sql`UPDATE registered_remote_solvers SET metadata='{}'::jsonb,
      auth_token_hash=${createHash("sha256").update(token).digest("hex")},credential_version=1,last_heartbeat_at=clock_timestamp()
      WHERE id=${solverId}::uuid`);
    await db.execute(sql`UPDATE solver_execution_pools SET enabled=true
      WHERE solver_implementation_id=${OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID}::uuid`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`);
    await db.execute(sql`UPDATE sync_api_permissions SET can_push=true WHERE data_type='polars'`);
    const heartbeat = (tx:DB,sample:typeof running,expected:string|undefined,demand=true) => withProgressiveSyncApi(tx,async app=>{
      const response = await app.inject({method:"POST",url:`/api/sync/v1/solvers/${solverId}/heartbeat`,
        headers:{"x-xfoilfoam-solver-token":token,...(expected ? {"x-xfoilfoam-fast-pilot-fence":"3"} : {})},payload:sample});
      expect(response.statusCode,response.body).toBe(200);
      expect(response.headers["x-xfoilfoam-fast-pilot-fence"]).toBe(expected);
      const names = {wake:"wake",rho:"rho-tail","rho-v2":"rho-tail-v2",gas:"gas-selector","gas-v2":"gas-selector-v2"};
      for (const [kind,name] of Object.entries(names))
        expect(response.headers[`x-xfoilfoam-fast-${name}-probe`],name)
          .toBe(demand && kind===family ? (v2 ? "2" : "1") : undefined);
    });
    await heartbeat(db,running,"ordinary");
    const preview = (tx:DB) => previewRegisteredShortWorkOnly(tx,solverId,until,REGISTERED_FAST_PILOT,reviews);
    if (selector) {
      const wrong = v2 ? {gasReviewSha256:digest} : {gasV2ReviewSha256:digest};
      for (const mismatched of [wrong,{...reviews,...wrong}])
        await expect(previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_FAST_PILOT,mismatched))
          .rejects.toThrow("matching active reviews");
      await expect(previewRegisteredShortWorkOnly(db,solverId,until,REGISTERED_FAST_PILOT,{...reviews,rhoReviewSha256:digest}))
        .rejects.toThrow("matching active reviews");
      await rollback(db,"gas gateway alone cannot authorize a worker",async tx=>{
        await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=metadata #- ARRAY['progressiveExecution',${workerKey}::text]
          WHERE id=${solverId}::uuid`);
        await expect(preview(tx)).rejects.toThrow("current capable worker");
      });
    } else if (scope.history) {
      await expect(preview(db)).rejects.toThrow("clean current nominations");
    } else {
      await expect(preview(db)).rejects.toThrow("paused campaign");
      await pauseCampaign(db,campaignId);
    }
    const freshId = family==="wake" ? await hook?.() : undefined;
    expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
    await expect(preview(db)).rejects.toThrow("idle registered solver");
    await heartbeat(db,disabled,"ordinary");
    if (family!=="wake") await rollback(db,"an old v1 pool cannot open an unused gas grant",async tx=>{
      await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=metadata #- '{progressiveExecution,fastGasProjectionVersion}'
        WHERE id=${solverId}::uuid`);
      await expect(preview(tx)).rejects.toThrow("current capable worker");
    });
    await rollback(db,"worker has not attested a fresh local drain",async tx=>{
      await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=metadata-'fastPilotDrainedAt'
        WHERE id=${solverId}::uuid`);
      await expect(preview(tx)).rejects.toThrow("idle registered solver");
    });
    const proposal = await preview(db);
    const enable = (sha:string) => enableRegisteredShortWorkOnly(db,solverId,until,sha,REGISTERED_FAST_PILOT,reviews);
    await expect(enable("0".repeat(64))).rejects.toThrow("preview changed");
    const opened = await enable(proposal.planSha256);
    expect(opened).toMatchObject({current:true,pilot_hold:true,plan:proposal.plan});
    const windowId = String(opened!.id);
    expect(await enable(proposal.planSha256)).toMatchObject({id:windowId});
    const verify = (tx: DB,id=windowId) => verifyRegisteredFastPilot(tx,solverId,id,proposal.planSha256);
    expect(await verify(db)).toMatchObject({id:windowId,current:true,pilot_hold:true});
    await expect(verify(db,randomUUID())).rejects.toThrow();
    await heartbeat(db,running,windowId);
    expect(await verify(db)).toMatchObject({id:windowId});
    const legacy = async (tx: DB) => withProgressiveSyncApi(tx,async app => {
      const response = await app.inject({method:"POST",url:"/api/sync/v1/sweeps/claim",
        headers:{"x-xfoilfoam-solver-token":token},payload:{solverId,limit:1}});
      expect(response.statusCode,response.body).toBe(200);
      expect(response.json()).toEqual({promise:null});
    });
    await legacy(db);
    if (freshId) await rollback(db,"a rehashed window cannot substitute the unreviewed sibling",async tx=>{
      const plan = {...proposal.plan,wakeUnitIds:[freshId]};
      await tx.execute(sql`UPDATE registered_short_work_only_windows SET
        plan=${JSON.stringify(plan)}::jsonb,plan_sha256=${analysisContentHash(plan)} WHERE id=${windowId}::uuid`);
      await heartbeat(tx,disabled,windowId,false);
      expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
    });
    await rollback(db,"bad window digest holds without falling back to grant demand",async tx=>{
      await tx.execute(sql`UPDATE registered_short_work_only_windows SET plan_sha256=repeat('0',64) WHERE id=${windowId}::uuid`);
      await heartbeat(tx,running,"hold",false);
    });
    await rollback(db,"worker drift while exclusively held",async tx=>{
      await tx.execute(sql`UPDATE registered_remote_solvers SET credential_version=2 WHERE id=${solverId}::uuid`);
      await heartbeat(tx,disabled,windowId,false);
      expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
    });
    await rollback(db,"global pause is stronger",async tx=>{
      await tx.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
      expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
    });
    if (scope.history) await rollback(db,"a stale page after opening blocks the whole claim",async tx=>{
      await tx.execute(sql`UPDATE progressive_fast_pass_targets SET dirty=true,ready_ids='{}'
        WHERE work_id=(SELECT work_id FROM progressive_cfd_units WHERE id=${scope.unitIds[0]}::uuid)`);
      expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
      expect(await tx.execute(sql`SELECT FROM progressive_fast_wake_claims WHERE unit_id=${scope.unitIds[0]}::uuid`)).toEqual([]);
    });
    const dispatch = await prepareProgressiveRemoteDispatch(db,solverId);
    if (dispatch.kind!=="prepared") throw Error(`Dedicated ${family} admission failed: ${dispatch.reason}`);
    const {scope:execution,contentSignature,request} = dispatch.envelope;
    expect(execution.units).toHaveLength(1);
    expect(scope.unitIds).toContain(execution.units[0].unitId);
    if (freshId) {
      expect(execution.units[0]).toMatchObject({ unitId:scope.unitIds[0],activeBudgetSeconds:scope.history ? 886 : 893 });
      expect(await db.execute(sql`SELECT spent.unit_id,spent.attempt_token FROM progressive_fast_wake_claims spent
        JOIN progressive_cfd_units u ON u.id=spent.unit_id AND u.lease_token=spent.attempt_token
        WHERE u.work_id=(SELECT work_id FROM progressive_cfd_units WHERE id=${freshId}::uuid)`))
        .toEqual([{ unit_id:scope.unitIds[0],attempt_token:execution.units[0].token }]);
    }
    if (family==="wake") expect(isFastWakeRequestV1(request)).toBe(true);
    else if (selector) {
      expect(request.solver).toMatchObject({flow_solver_family:"rhoSimpleFoam",fast_gas_selector_version:v2 ? 2 : 1,n_iterations:2300});
      expect(request.resources).toMatchObject({case_solver_budget_seconds:900});
      expect(request.solver).not.toHaveProperty("fast_rho_tail_version");
      expect(request.airfoil.points[0]).toEqual(request.airfoil.points.at(-1));
    } else expect(request.solver).toMatchObject({flow_solver_family:"rhoSimpleFoam",fast_rho_tail_version:1});
    const disable = async (tx:DB) => {
      if (family==="wake") await disableFastWakePolicy(tx,scope,digest);
      else if (v2) await (await import("../src/progressive-fast-rho-tail-policy")).disableFastGasSelectorPolicyV2(tx,scope,digest);
      else if (family==="gas") await (await import("../src/progressive-fast-rho-tail-policy")).disableFastGasSelectorPolicy(tx,scope,digest);
      else await (await import("../src/progressive-fast-rho-tail-policy")).disableFastRhoTailPolicy(tx,scope,digest);
    };
    await verifyPilotWithdrawal(db,dispatch.envelope,campaignId,async tx=>{
      // The claimed attempt is closed. Probe after spend and after disabling
      // any remaining grants, even on fleet ticks without a fence request.
      await heartbeat(tx,gatewayOnly,undefined);
      await disable(tx);
      await expect(verify(tx)).rejects.toThrow();
      const stale = structuredClone(gatewayOnly);
      stale.metadata.progressiveExecutionObservedAt = new Date(Date.now()-120_000).toISOString();
      await heartbeat(tx,stale,windowId,false);
      const unsupported = structuredClone(gatewayOnly);
      delete unsupported.metadata.progressiveExecution[selector ? (v2 ? "fastGasSelectorV2GatewayVersion" : "fastGasSelectorGatewayVersion")
        : family==="wake" ? "fastWakeGatewayVersion" : "fastRhoTailGatewayVersion"];
      await heartbeat(tx,unsupported,windowId,false);
      await heartbeat(tx,gatewayOnly,undefined);
      expect(await fastPilotDrained(tx,solverId)).toBe(false);
      await heartbeat(tx,disabled,windowId);
      expect(await fastPilotDrained(tx,solverId)).toBe(true);
      expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
      await endRegisteredShortWorkOnly(tx,solverId,windowId);
      await heartbeat(tx,disabled,"ordinary",false);
    });
    const input = {solverId,executionId:execution.executionId,contentSignature};
    const start = (tx:DB) => authorizeProgressiveRemoteStart(tx,{...input,pilotWindowId:windowId});
    expect(await authorizeProgressiveRemoteStart(db,input)).toMatchObject({kind:"wait"});
    expect(await authorizeProgressiveRemoteStart(db,{...input,pilotWindowId:randomUUID()})).toMatchObject({kind:"wait"});
    await rollback(db,"review withdrawn before start",async tx=>{
      await disable(tx);
      expect(await start(tx)).toMatchObject({kind:"wait"});
    });
    if (selector) await rollback(db,"selector readiness lost before start",async tx=>{
      await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=metadata #- ARRAY['progressiveExecution',${workerKey}::text]
        WHERE id=${solverId}::uuid`);
      await expect(verify(tx)).rejects.toThrow("not current and bound");
      expect(await start(tx)).toMatchObject({kind:"wait"});
    });
    const startBody = await withProgressiveSyncApi(db,async app=>{
      const response = await app.inject({method:"POST",url:`/api/sync/v1/progressive-executions/${execution.executionId}/start`,
        headers:{"x-xfoilfoam-solver-token":token},payload:{contentSignature,pilotWindowId:windowId}});
      expect(response.statusCode,response.body).toBe(200);
      return response.body;
    });
    const authorized = JSON.parse(startBody).decision;
    expect(authorized).toMatchObject({kind:"authorized",expiresAt:until.toISOString()});
    expect(await start(db)).toEqual(authorized);
    if (family!=="wake") await rollback(db,"old projection contract cannot replay an authorization",async tx=>{
      await tx.execute(sql`UPDATE registered_remote_solvers SET metadata=metadata #- '{progressiveExecution,fastGasProjectionVersion}'
        WHERE id=${solverId}::uuid`);
      expect(await start(tx)).toMatchObject({kind:"wait"});
    });
    await verifyPilotResume(db,dispatch.envelope,token,windowId,startBody);
    await rollback(db,"expired exclusive window cannot issue, replay or release itself",async tx=>{
      const past = new Date(Date.now()-60_000).toISOString();
      const plan = {...proposal.plan,expiresAt:past};
      await tx.execute(sql`UPDATE registered_short_work_only_windows SET opened_at=clock_timestamp()-interval '2 minutes',
        expires_at=${past}::timestamptz,plan=${JSON.stringify(plan)}::jsonb,plan_sha256=${analysisContentHash(plan)}
        WHERE id=${windowId}::uuid`);
      expect(await registeredShortWorkOnlyStatus(tx,solverId)).toMatchObject({current:false,pilot_hold:true});
      await expect(verify(tx)).rejects.toThrow();
      await heartbeat(tx,running,windowId);
      expect(await start(tx)).toMatchObject({kind:"wait"});
      expect(await prepareProgressiveRemoteDispatch(tx,solverId)).toMatchObject({kind:"waiting"});
      await legacy(tx);
      const other = await previewRegisteredShortWorkOnly(tx,solverId,until);
      await expect(enableRegisteredShortWorkOnly(tx,solverId,until,other.planSha256)).rejects.toThrow("active short-work-only");
    });
    // The gas journey deliberately leaves a second unreviewed fresh target.
    // Even an accidental campaign resume cannot expose it on this worker.
    expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
    const [paused] = await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${campaignId}::uuid`);
    expect(paused.status).toBe("paused");
    if (family==="gas" || family==="gas-v2") await hook(dispatch.envelope);
    await resumeCampaign(db,campaignId);
    expect(await prepareProgressiveRemoteDispatch(db,solverId)).toMatchObject({kind:"waiting"});
    expect(await start(db)).toMatchObject({kind:"wait"});
    await endRegisteredShortWorkOnly(db,solverId,windowId);
    expect(await start(db)).toMatchObject({kind:"wait"});
    if (family==="rho") await hook?.(dispatch.envelope,windowId);
    return dispatch.envelope;
  } finally {
    if (priorRole===undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE=priorRole;
  }
}

export async function verifyFastWakePilot(
  root: DB, envelope: Envelope, archive: RetainWakeArchive,
) {
  await rollback(root,"reviewed FAST wake pilot",async db => {
    const operation = outerOperation(db);
    const [parent] = await db.execute(sql`
      SELECT campaign_id,plan_revision_id FROM progressive_generations WHERE id=${envelope.scope.generationId}::uuid`);
    const campaign = { campaignId: String(parent.campaign_id),planRevisionId: String(parent.plan_revision_id),
      epochId: envelope.scope.epochId };
    const scope = { ...campaign,solverId: envelope.solverId,generationId: envelope.scope.generationId,
      expiresAt: new Date(Date.now()+3600_000).toISOString(),unitIds: envelope.scope.units.map(unit => unit.unitId) };
    const adopt = async (tx: DB) => {
      const approval = await previewFastPassPolicy(tx,campaign);
      await activateFastPassPolicy(tx,campaign,approval.reviewSha256);
      await refreshFastPassTargets(tx,scope.epochId);
    };
    await rollback(db,"no cold retry proof",async tx => {
      await diagnosticParent(tx,envelope,"hard_solver",{ cold:false });
      await adopt(tx);
      await expect(previewFastWakePolicy(outerOperation(tx),scope)).rejects.toThrow("cold steady fallback");
    });
    await diagnosticParent(db,envelope,"hard_solver",{ cold:true });
    await expect(previewFastWakePolicy(operation,scope)).rejects.toThrow("FAST membership");
    await adopt(db);
    expect(await claim(db,envelope,false,true,1)).toEqual([]);
    await assertNoDiagnosticPublication(db,envelope);
    const before = await protectedState(db,envelope);
    const { review,reviewSha256 } = await previewFastWakePolicy(operation,scope);
    expect(review.units.map(unit => unit.remainingSeconds)).toEqual([893,893]);
    expect(await protectedState(db,envelope)).toEqual(before);
    await expect(activateFastWakePolicy(operation,{ ...scope,unitIds:[...scope.unitIds].reverse() },reviewSha256))
      .rejects.toThrow("reviewed scope");
    await expect(activateFastWakePolicy(operation,{ ...scope,unitIds:[scope.unitIds[0],scope.unitIds[0]] },reviewSha256))
      .rejects.toThrow("distinct");
    await expect(activateFastWakePolicy(operation,{ ...scope,planRevisionId: randomUUID() },reviewSha256))
      .rejects.toThrow("plan");
    await expect(activateFastWakePolicy(operation,{ ...scope,expiresAt:new Date(0).toISOString() },reviewSha256))
      .rejects.toThrow("expired");
    await rollback(db,"stale operator review",async tx => {
      await tx.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds
        WHERE id=${scope.unitIds[0]}::uuid`);
      await expect(activateFastWakePolicy(outerOperation(tx),scope,reviewSha256)).rejects.toThrow("allocation");
    });
    expect(await activateFastWakePolicy(operation,scope,reviewSha256)).toMatchObject({ activated:true,enabled:true });
    expect(await protectedState(db,envelope)).toEqual(before);
    expect(await activateFastWakePolicy(operation,scope,reviewSha256)).toMatchObject({ activated:false,enabled:true });
    await refreshFastPassTargets(db,scope.epochId);
    const [page] = await db.execute(sql`SELECT ready_ids, dirty FROM progressive_fast_pass_targets
      WHERE work_id=${review.units[0].workId}::uuid`);
    expect(page).toEqual({ dirty:false, ready_ids:[expect.stringMatching(/^[0-9a-f-]{36}$/)] });
    expect(scope.unitIds).toContain((page.ready_ids as string[])[0]);
    await rollback(db,"dedicated paused compact wake",tx=>verifyDedicatedFastWindow(tx,scope,reviewSha256,"wake"));
    // Missing or malformed observations must leave the one claim unspent.
    const unsupported = [undefined,null,0,2,"1" as unknown as number,true as unknown as number];
    for (const version of unsupported) expect(await claim(db,envelope,false,true,version)).toEqual([]);
    expect(await claim(db,envelope,false,false,1)).toEqual([]);
    expect(await claim(db,{ ...envelope,solverId:randomUUID() },false,true,1)).toEqual([]);
    expect(await claim(db,envelope,true,true,1)).toEqual([]);
    expect(await protectedState(db,envelope)).toEqual(before);
    await rollback(db,"disabled stale page",async tx => {
      await disableFastWakePolicy(tx,scope,reviewSha256);
      await tx.execute(sql`UPDATE progressive_fast_pass_targets SET dirty=false,checked_at=clock_timestamp(),
        ready_ids=${sql.param(scope.unitIds)}::uuid[] WHERE work_id=${review.units[0].workId}::uuid`);
      expect(await claim(tx,envelope,false,true,1)).toEqual([]);
      expect(await activateFastWakePolicy(outerOperation(tx),scope,reviewSha256)).toMatchObject({ activated:false,enabled:false });
    });
    const batch = await claim(db,envelope,false,true,1);
    expect(batch).toHaveLength(1);
    const [lease] = batch;
    const owner = review.units.find(unit => unit.unitId===lease.id)!;
    const [base] = await db.execute(sql`SELECT recipe FROM progressive_cfd_units WHERE id=${lease.id}::uuid`);
    const recipe = base.recipe as typeof lease.recipe;
    expect(lease.recipe).toEqual({ ...recipe, mesh:{ ...recipe.mesh as object,mesher:FAST_WAKE_MESHER } });
    expect(lease.remainingActiveSeconds).toBe(893);
    await expect(materializeProgressiveCfdExecution(db,{ ...lease,recipe })).rejects.toThrow("sealed scope");
    await expect(materializeProgressiveCfdExecution(db,{ ...lease,recipe:{ ...lease.recipe,
      mesh:{ ...lease.recipe.mesh as object,nWake:19_999 } } })).rejects.toThrow("sealed scope");
    for (const version of unsupported) await expect(compose(db,envelope,batch,version))
      .rejects.toThrow("FAST wake requires one eligible registered v1 executor");
    await disableFastWakePolicy(db,scope,reviewSha256);
    const next = await bindNext(db,envelope,batch,1);
    expect(isFastWakeRequestV1(next.request)).toBe(true);
    expect(next.scope.recipeId).toBe(owner.recipeId);
    expect(next.request.mesh).toEqual({ ...envelope.request.mesh,mesher:FAST_WAKE_MESHER });
    expect(next.request.solver).toEqual({ ...envelope.request.solver,rans_failure_policy:"continue" });
    expect(next.scope.units).toEqual([{ unitId:lease.id,token:lease.token,alpha:lease.alpha,activeBudgetSeconds:893 }]);
    expect(await db.execute(sql`SELECT attempt_token FROM progressive_fast_wake_claims WHERE unit_id IN (${unitIds(envelope)})`))
      .toEqual([{ attempt_token:lease.token }]);
    const credited = async (tx: DB = db) => (await tx.execute(sql`SELECT ${fastRansCreditSql()} AS credited
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id WHERE unit.id=${lease.id}::uuid`))[0].credited;
    expect(await credited()).toBe(false);
    await rollback(db,"a rejected compact hold remains immutable evidence without credit",async tx => {
      await exerciseFastPilotReport(tx,next,archive,"rejected");
      expect(await credited(tx)).toBe(false);
    });
    await rollback(db,"signed log metadata cannot replace the verified archive member",async tx => {
      await exerciseFastPilotReport(tx,next,archive,"changed-log");
      expect(await credited(tx)).toBe(false);
    });
    await exerciseFastPilotReport(db,next,archive,"accepted");
    expect(await credited()).toBe(true);
    await refreshFastPassTargets(db,scope.epochId);
    expect(await db.execute(sql`SELECT credited FROM progressive_fast_pass_targets WHERE work_id=${lease.workId}::uuid`))
      .toEqual([{ credited:1 }]);
    expect(await claim(db,envelope,false,true,1)).toEqual([]);
    expect(await activateFastWakePolicy(operation,scope,reviewSha256)).toMatchObject({ activated:false,enabled:false });
    expect(await db.execute(sql`SELECT outcome,active_seconds FROM progressive_cfd_attempts WHERE token=${owner.parentToken}::uuid`))
      .toEqual([{ outcome:"failed",active_seconds:7 }]);
    await db.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
      WHERE result_attempt_id IN (SELECT result_attempt_id FROM progressive_cfd_evidence WHERE attempt_token=${lease.token}::uuid)`);
    expect(await credited()).toBe(false);
  });
}

export async function verifyPaidHistoryWakePilot(root: DB, initial: Envelope, archive: RetainWakeArchive) {
  await rollback(root,"two paid stock failures, immutable deferred plan, one V3 steady opportunity",async db=>{
    const {solverId,scope:{epochId,generationId,units}} = initial;
    const unitId=units[0].unitId;
    const [parent] = await db.execute(sql`SELECT campaign_id,plan_revision_id,scope_signature FROM progressive_generations
      WHERE id=${generationId}::uuid`);
    const campaign = {campaignId:String(parent.campaign_id),planRevisionId:String(parent.plan_revision_id),epochId};
    const {parseFastWakePolicyCli} = await import("../../../apps/sweeper/src/fast-wake-policy-cli");
    const argv = ["preview","--campaign-id",campaign.campaignId,"--plan-revision-id",campaign.planRevisionId,
      "--generation-id",generationId,"--epoch-id",epochId,"--solver-id",solverId,"--unit-id",unitId,
      "--expires-at",new Date(Date.now()+3600_000).toISOString()];
    const historyArgs=["--history","two-paid-hard-v1"];
    expect(()=>parseFastWakePolicyCli([...argv,...historyArgs,...historyArgs])).toThrow();
    expect(()=>parseFastWakePolicyCli([...argv,"--history","any-failure"])).toThrow();
    const {scope}=parseFastWakePolicyCli([...argv,...historyArgs]);
    const {history:_,...ordinary} = scope;
    const operation = outerOperation(db);
    const fail = async (e:Envelope)=>{
      await diagnosticParent(db,e,"hard_solver",{cold:true,failedJob:true});
      await pending(db,e);
    };
    await fail(initial);
    const repeated = await claim(db,initial);
    expect(repeated).toHaveLength(2);
    const second = await bindNext(db,initial,repeated);
    expect(second.scope.recipeId).toBe(initial.scope.recipeId);
    expect(second.scope.units.map(u=>u.activeBudgetSeconds)).toEqual([893,893]);
    await fail(second);
    const recovery = {simJobId:second.scope.executionId,mode:"dry-run" as const};
    const proposal = await recoverTargetedDiagnosticRetries(operation,recovery);
    expect(proposal.eligible).toBe(2);
    expect(await recoverTargetedDiagnosticRetries(operation,{...recovery,mode:"apply",expectedSignature:proposal.scopeSignature}))
      .toMatchObject({inserted:2});
    const pass = await previewFastPassPolicy(db,campaign);
    await activateFastPassPolicy(db,campaign,pass.reviewSha256);
    await expect(previewFastWakePolicy(operation,ordinary)).rejects.toThrow("missing failed parent");
    await expect(previewFastWakePolicy(operation,scope)).rejects.toThrow("non-paused");
    const {pauseCampaign,resumeCampaign} = await import("../src/campaigns");
    await pauseCampaign(db,campaign.campaignId);
    await expect(previewFastWakePolicy(operation,{...scope,unitIds:Array.from({length:9},()=>randomUUID())}))
      .rejects.toThrow("1–8 distinct");
    await expect(previewFastWakePolicy(operation,{...scope,unitIds:units.map(u=>u.unitId)})).rejects.toThrow();
    const snapshot = (tx:DB)=>tx.execute(sql`SELECT to_jsonb(p) AS plan,to_jsonb(a) AS attempt
      FROM progressive_cfd_recovery_plans p JOIN progressive_cfd_attempts a ON a.unit_id=p.unit_id
      WHERE p.unit_id IN (${unitIds(initial)}) AND a.sim_job_id IN (${initial.scope.executionId}::uuid,${second.scope.executionId}::uuid)
      ORDER BY a.token`);
    const before = await snapshot(db);
    expect(before).toHaveLength(4);
    await rollback(db,"the deferred plan must authenticate against the second parent",async tx=>{
      await shadow(tx,"progressive_cfd_recovery_plans");
      await tx.execute(sql`UPDATE pg_temp.progressive_cfd_recovery_plans SET diagnostic_signature=repeat('0',64)
        WHERE unit_id=${unitId}::uuid`);
      await expect(previewFastWakePolicy(outerOperation(tx),scope)).rejects.toThrow(/authenticated targeted source|deferred plan differs/);
    });
    const {review,reviewSha256}=await previewFastWakePolicy(operation,scope);
    const {workId,deferred} = review.units[0];
    expect(deferred).toMatchObject({firstToken:units[0].token,firstJob:initial.scope.executionId,firstSeconds:7,secondSeconds:7});
    expect(review.units[0]).toMatchObject({executionId:second.scope.executionId,remainingSeconds:886});
    const recover = (tx:DB,token:string)=>tx.execute(sql`INSERT INTO progressive_cfd_recovery_claims
      (attempt_token,recovery_plan_id) VALUES (${token}::uuid,${deferred!.planId}::uuid)`);
    await rollback(db,"a competing recovery wins before activation",async tx=>{
      await recover(tx,units[0].token);
      await expect(activateFastWakePolicy(outerOperation(tx),scope,reviewSha256)).rejects.toThrow("recovery ownership");
    });
    await expect(activateFastWakePolicy(operation,scope,"0".repeat(64))).rejects.toThrow("source changed");
    expect(await activateFastWakePolicy(operation,scope,reviewSha256)).toMatchObject({activated:true,enabled:true});
    expect(await activateFastWakePolicy(operation,scope,reviewSha256)).toMatchObject({activated:false});
    await expect(previewFastWakePolicy(operation,{...scope,unitIds:[units[1].unitId]})).rejects.toThrow("missing failed parent");
    const next = await verifyDedicatedFastWindow(db,scope,reviewSha256,"wake",async()=>{
      const refresh={...campaign,generationId,scopeSignature:String(parent.scope_signature),workIds:[workId],
        expiresAt:new Date(Date.now()+300_000).toISOString()};
      const preview=await previewPausedFastPassRefresh(db,refresh);
      expect(preview.review.targets).toMatchObject([{credited:0,quota:2,nominations:[{unitId},{unitId:null}]}]);
      const applied=await applyPausedFastPassRefresh(db,refresh,preview.reviewSha256);
      if (!applied.applied) throw Error("Missing clean paired-history nominations");
      const freshId=applied.nominations[1].unitId;
      await rollback(db,"no ordinary history claim on resume",async tx=>{
        await resumeCampaign(tx,campaign.campaignId);
        expect(await claim(tx,initial,true,true,1)).toEqual([]);
        expect(await claim(tx,initial,false,true,1)).toMatchObject([{id:freshId}]);
      });
      return freshId;
    });
    const paid=next.scope.units[0];
    expect(paid).toMatchObject({unitId,activeBudgetSeconds:886});
    expect(next.scope.recipeId).not.toBe(initial.scope.recipeId);
    expect(next.request.mesh).toMatchObject({mesher:FAST_WAKE_MESHER});
    const state=async(tx:DB)=>(await tx.execute(sql`SELECT unit.state,unit.attempts,unit.active_seconds,
      ${fastRansCreditSql()} AS credited FROM progressive_cfd_units unit JOIN progressive_work work ON unit.work_id=work.id
      JOIN progressive_generations generation ON generation.id=work.generation_id WHERE unit.id=${unitId}::uuid`))[0];
    const held=async(tx:DB)=>{
      expect(await snapshot(tx)).toEqual(before);
      expect(await tx.execute(sql`SELECT FROM progressive_cfd_recovery_claims WHERE recovery_plan_id=${deferred!.planId}::uuid`)).toEqual([]);
      expect(await tx.execute(sql`SELECT attempt_token FROM progressive_fast_wake_claims WHERE unit_id=${unitId}::uuid`))
        .toEqual([{attempt_token:paid.token}]);
      expect(await retryTerminalProgressiveNoEvidenceGaps(tx)).toBe(0);
      expect(await claim(tx,initial,true,true,1)).toEqual([]);
    };
    expect(await state(db)).toMatchObject({state:"leased",attempts:3,active_seconds:14,credited:false});
    await expect(db.transaction(tx=>recover(tx as unknown as DB,paid.token))).rejects.toThrow();
    await rollback(db,"rejected wake retains its plan and evidence",async tx=>{
      await exerciseFastPilotReport(tx,next,archive,"rejected");
      expect(await state(tx)).toMatchObject({state:"gap",attempts:3,credited:false});
      await held(tx);
    });
    await rollback(db,"verified but wrong momentum scheme cannot authorize completion or a fourth attempt",async tx=>{
      await exerciseFastPilotReport(tx,next,archive,"wrong-order");
      expect(await state(tx)).toMatchObject({state:"gap",attempts:3,active_seconds:15,credited:false});
      await held(tx);
    });
    await rollback(db,"no charged fourth attempt after never-start",async tx=>{
      await cancelNeverStarted(tx,next);
      expect(await state(tx)).toMatchObject({state:"gap",attempts:3,active_seconds:14,credited:false});
      await held(tx);
    });
    const { verifyPaidFastClassificationRace,verifyFailedPaidFastEvidenceRecheck } = await import("./paid-fast-classification-fixture");
    await rollback(db,"settlement waits for classification instead of spending a paid success as a gap",async tx=>{
      await exerciseFastPilotReport(tx,next,archive,"accepted",{afterArchive:verifyPaidFastClassificationRace});
      expect(await state(tx)).toMatchObject({state:"complete",attempts:3,credited:true});
      await held(tx);
    });
    await rollback(db,"exact historical paid failure is rechecked without a new start",async tx=>{
      await (await import("../src/campaigns")).pauseCampaign(tx,campaign.campaignId);
      await disableFastWakePolicy(tx,scope,reviewSha256);
      await exerciseFastPilotReport(tx,next,archive,"accepted",{afterArchive:verifyFailedPaidFastEvidenceRecheck});
      expect(await state(tx)).toMatchObject({state:"complete",attempts:3,active_seconds:15,credited:true});
      await held(tx);
    });
    await exerciseFastPilotReport(db,next,archive,"accepted");
    expect(await state(db)).toMatchObject({state:"complete",attempts:3,credited:true});
    await held(db);
    await refreshFastPassTargets(db,epochId);
    expect(await db.execute(sql`SELECT credited FROM progressive_fast_pass_targets WHERE work_id=${workId}::uuid`)).toEqual([{credited:1}]);
    await db.execute(sql`UPDATE solver_evidence_archives SET state='superseded',"supersededAt"=clock_timestamp()
      WHERE result_attempt_id IN (SELECT result_attempt_id FROM progressive_cfd_evidence WHERE attempt_token=${paid.token}::uuid)`);
    expect(await state(db)).toMatchObject({credited:false});
    await held(db);
  });
}

export async function verifyPairedFastWakePilot(root: DB, envelope: Envelope) {
  await rollback(root,"two failed anchors and one reviewed wake on an incomplete polar",async db => {
    const { solverId,scope:{ generationId,epochId,units } } = envelope;
    const [parent] = await db.execute(sql`SELECT campaign_id,plan_revision_id,scope_signature FROM progressive_generations
      WHERE id=${generationId}::uuid`);
    const campaign = { campaignId:String(parent.campaign_id),planRevisionId:String(parent.plan_revision_id),epochId };
    const unitId = units[0].unitId;
    const scope = { ...campaign,solverId,generationId,unitIds:[unitId],expiresAt:new Date(Date.now()+3600_000).toISOString() };
    await diagnosticParent(db,envelope,"hard_solver",{ cold:true });
    // Historical completion retries already went through requeue before adoption.
    // Settlement alone leaves these two physical failures as gaps.
    await pending(db,envelope);
    expect(await db.execute(sql`SELECT u.id FROM progressive_cfd_units u JOIN progressive_cfd_attempts a ON a.unit_id=u.id
      WHERE u.id IN (${unitIds(envelope)}) AND u.state='pending' AND u.attempts=1 AND a.outcome='failed'`)).toHaveLength(2);
    const pass = await previewFastPassPolicy(db,campaign);
    await activateFastPassPolicy(db,campaign,pass.reviewSha256);
    const operation = outerOperation(db);
    const { review,reviewSha256 } = await previewFastWakePolicy(operation,scope);
    const { workId } = review.units[0];
    expect(await activateFastWakePolicy(operation,scope,reviewSha256)).toMatchObject({ activated:true,enabled:true });
    // Keep the entire unreviewed position and the original signed attempts for comparison after start.
    const untouched = () => db.execute(sql`SELECT to_jsonb(u) AS row FROM progressive_cfd_units u
      WHERE work_id=${workId}::uuid AND id<>${unitId}::uuid ORDER BY ordinal`);
    const history = () => db.execute(sql`SELECT to_jsonb(a) AS row FROM progressive_cfd_attempts a
      WHERE a.sim_job_id=${envelope.scope.executionId}::uuid ORDER BY a.token`);
    const prior = await history();
    let before: unknown;
    await verifyDedicatedFastWindow(db,scope,reviewSha256,"wake",async () => {
      const refresh = { ...campaign,generationId,scopeSignature:String(parent.scope_signature),
        workIds:[workId],expiresAt:new Date(Date.now()+300_000).toISOString() };
      const preview = await previewPausedFastPassRefresh(db,refresh);
      expect(preview.review.targets).toMatchObject([{ required:26,credited:0,quota:2,
        nominations:[{unitId},{unitId:null}] }]);
      const applied = await applyPausedFastPassRefresh(db,refresh,preview.reviewSha256);
      if (!applied.applied) throw Error("Paused FAST pair was not published");
      const freshId = applied.nominations[1].unitId;
      expect(await db.execute(sql`SELECT ready_ids FROM progressive_fast_pass_targets
        WHERE work_id=${workId}::uuid AND NOT dirty AND NOT high`)).toEqual([{ready_ids:[unitId,freshId]}]);
      before = await untouched();
      expect(before).toMatchObject([{row:{id:units[1].unitId,state:"pending",attempts:1}},
        {row:{id:freshId,state:"pending",attempts:0,active_seconds:0,purpose:"adaptive"}}]);
      await rollback(db,"ordinary registration still gives the untouched angle priority",async tx=>{
        await (await import("../src/campaigns")).resumeCampaign(tx,campaign.campaignId);
        const batch = await claim(tx,envelope,false,true,1);
        expect(batch).toMatchObject([{id:freshId,recipe:{mesh:{mesher:"blockmesh-cgrid"}}}]);
      });
      return freshId;
    });
    expect(await untouched()).toEqual(before);
    expect(await history()).toEqual(prior);
    expect(await db.execute(sql`SELECT dirty,ready_ids FROM progressive_fast_pass_targets WHERE work_id=${workId}::uuid`))
      .toEqual([{ dirty:true,ready_ids:[] }]);
  });
}

export async function verifyFastWakePreference(root: DB, envelope: Envelope) {
  await rollback(root,"current pass FAST wake preference",async db => {
    const operation = outerOperation(db);
    const { solverId,scope:{ generationId,epochId,units } } = envelope;
    const [parent] = await db.execute(sql`SELECT campaign_id,plan_revision_id FROM progressive_generations
      WHERE id=${generationId}::uuid`);
    const campaign = { campaignId:String(parent.campaign_id),planRevisionId:String(parent.plan_revision_id),epochId };
    const unitId = units[0].unitId;
    const scope = { ...campaign,solverId,generationId,unitIds:[unitId],expiresAt:new Date(Date.now()+3600_000).toISOString() };
    const heads = fastWakeHeadsSql(campaign.campaignId,campaign.planRevisionId,epochId,solverId);
    const select = (tx: DB,fastWakeVersion?: number) => claimProgressiveCfdBatch(tx,{
      owner:"registered-fast-preference",leaseSeconds:120,maximumUnits:1,remoteSolverId:solverId,
      solverBudgetVersion:2,localTimeStepVersion:1,fastWakeVersion,acquireAdmissionAfterCampaign:true,
    });
    await diagnosticParent(db,envelope,"hard_solver",{ cold:true });
    const pass = await previewFastPassPolicy(db,campaign);
    await activateFastPassPolicy(db,campaign,pass.reviewSha256);
    await refreshFastPassTargets(db,epochId);
    expect(await db.execute(heads)).toEqual([]);
    const [empty] = await db.execute(sql`EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) ${heads}`);
    expect(JSON.stringify(empty)).not.toMatch(/progressive_cfd_units|progressive_fast_pass_targets/);
    const { review,reviewSha256 } = await previewFastWakePolicy(operation,scope);
    const { workId } = review.units[0];
    await activateFastWakePolicy(operation,scope,reviewSha256);
    await refreshFastPassTargets(db,epochId);
    const [other] = await db.execute(sql`SELECT work_id,ready_ids FROM progressive_fast_pass_targets
      WHERE generation_id=${generationId}::uuid AND work_id<>${workId}::uuid AND NOT dirty AND NOT high`);
    expect(other.ready_ids).toHaveLength(2);
    const pilotPage = sql`SELECT ready_ids FROM progressive_fast_pass_targets
      WHERE work_id=${workId}::uuid AND NOT dirty AND NOT high`;
    const [page] = await db.execute(pilotPage);
    expect(page.ready_ids).toEqual([expect.any(String),unitId]);
    // Both positions fit at quota two. The untouched position on this polar
    // must keep its turn even with an executor that can use the grant.
    const [fresh] = await claim(db,envelope,false,true,1);
    expect(fresh).toMatchObject({ workId,alpha:13,recipe:{ mesh:{ mesher:"blockmesh-cgrid" } } });
    await refreshFastPassTargets(db,epochId);
    expect(await db.execute(pilotPage)).toEqual([{ ready_ids:[unitId] }]);
    const expectOtherFresh = async (tx: DB,version?: number) => {
      const batch = await select(tx,version);
      expect(batch).toHaveLength(1);
      expect(batch[0]).toMatchObject({ stage:2,workId:other.work_id,recipe:{ mesh:{ mesher:"blockmesh-cgrid" } } });
      expect(other.ready_ids).toContain(batch[0].id);
    };
    await rollback(db,"unsupported registered worker keeps ordinary supply",tx => expectOtherFresh(tx));
    await rollback(db,"later quota cannot jump the frontier",async tx => {
      // Exercise a clean but out-of-pass scheduler projection only. The other
      // polar still pins quota two. No result or evidence row is created.
      await tx.execute(sql`UPDATE progressive_fast_pass_targets SET credited=2 WHERE work_id=${workId}::uuid`);
      await expectOtherFresh(tx,1);
    });
    await rollback(db,"reviewed metadata drift releases the preferred position",async tx => {
      await tx.execute(sql`UPDATE progressive_cfd_units SET error='changed after review' WHERE id=${unitId}::uuid`);
      await refreshFastPassTargets(tx,epochId);
      expect(await tx.execute(pilotPage)).toEqual([{ ready_ids:[unitId] }]);
      await expectOtherFresh(tx,1);
      expect(await tx.execute(heads)).toEqual([{ unit_id:unitId }]);
    });
    const preferred = await select(db,1);
    expect(preferred).toHaveLength(1);
    expect(preferred[0]).toMatchObject({ id:unitId,workId,stage:2,remainingActiveSeconds:893,
      recipe:{ mesh:{ mesher:FAST_WAKE_MESHER } } });
    expect(await db.execute(heads)).toEqual([]);
    await refreshFastPassTargets(db,epochId);
    await expectOtherFresh(db,1);
    expect(await db.execute(sql`SELECT attempt_token FROM progressive_fast_wake_claims WHERE unit_id=${unitId}::uuid`))
      .toEqual([{ attempt_token:preferred[0].token }]);
  });
}

async function cancelNeverStarted(db: DB, envelope: Envelope, settlementDb: DB = db, automatic = false) {
  const report: ProgressiveRemoteReport = {
    version: 1,solverId: envelope.solverId,promiseId: envelope.promiseId,executionId: envelope.scope.executionId,
    assignmentSignature: envelope.contentSignature,sequence: 1,
    status: { job_id: envelope.scope.executionId,state: "cancelled",completed_cases: 0,total_cases: 0 },
    result: null,stopProof: { version: 1,job_id: envelope.scope.executionId,execution_stopped: true,producer_stopped: true,
      namespace_verified: true,remaining: [],observed_at: new Date().toISOString(),error: null,
      fence: "cancel_marker",ownership_basis: "never_started_cancellation_fence" },
  };
  await deliver(db,envelope,[report]);
  expect(await settleProgressiveRemoteJob(settlementDb,envelope.scope.executionId)).toMatchObject({ kind: "settled" });
  expect(await db.execute(sql`SELECT active_seconds,outcome FROM progressive_cfd_attempts
    WHERE sim_job_id=${envelope.scope.executionId}::uuid ORDER BY unit_id`))
    .toEqual(envelope.scope.units.map(() => ({ active_seconds: 0,outcome: "cancelled" })));
  if (!automatic) await db.execute(sql`DELETE FROM progressive_diagnostic_retry_reviews WHERE unit_id IN (${unitIds(envelope)})`);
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
      if (options.failure === "material_domain") {
        expect(options.expectIneligible).toBe(true);
        const repeated = await protectedState(connection,parent.envelope);
        const units = await connection.execute(sql`SELECT state,attempts,active_seconds,active_budget_seconds
          FROM progressive_cfd_units WHERE id IN (${unitIds(initial)})`);
        expect(units).toHaveLength(initial.scope.units.length);
        for (const unit of units) {
          expect(unit).toMatchObject({ state: "gap",attempts: 2,active_seconds: 14 });
          expect(Number(unit.active_budget_seconds)).toBeGreaterThan(14);
        }
        // Both actual signed failures are already settled. Requeue now rejects
        // before any further plan or claim, even with allocation remaining.
        await expect(pending(connection,parent.envelope)).rejects.toThrow(
          `Completion retry candidate count changed: expected ${initial.scope.units.length}, found 0`);
        expect(await claim(connection,parent.envelope)).toEqual([]);
        expect(await retryTerminalProgressiveNoEvidenceGaps(connection)).toBe(0);
        expect(await protectedState(connection,parent.envelope)).toEqual(repeated);
        expect(await plans(connection,parent.envelope)).toEqual([]);
        // Also retain the later selector/claim refusal for historical pending
        // rows without removing either diagnosis or granting new allowance.
        await connection.execute(sql`UPDATE progressive_cfd_units SET state='pending'
          WHERE id IN (${unitIds(initial)})`);
        await connection.execute(sql`UPDATE progressive_work SET state='pending',error=NULL,completed_at=NULL
          WHERE id IN (SELECT work_id FROM progressive_cfd_units WHERE id IN (${unitIds(initial)}))`);
        // A scheduling fence must not be the reason this legacy row is denied.
        expect(await automaticReviews(connection,parent.envelope)).toEqual([]);
      } else await pending(connection,parent.envelope);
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
      if (options.secondNoStart || (options.failure === "material_domain" && options.physicalFailures === 2))
        expect(await claim(connection,envelope)).toEqual([]);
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
      rans_failure_policy: "continue",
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
  await rollback(db,"Keep non-first historical job conflict ownership exact",async scoped => {
    const [sourceAttempt] = await scoped.execute(sql`SELECT * FROM progressive_cfd_attempts
      WHERE sim_job_id=${executionId}::uuid ORDER BY token LIMIT 1`);
    expect(sourceAttempt).toBeTruthy();
    const compact = executionId.replaceAll("-","");
    const successor = (BigInt(`0x${compact}`)+1n).toString(16).padStart(32,"0");
    const historicalJobId = `${successor.slice(0,8)}-${successor.slice(8,12)}-${successor.slice(12,16)}-${successor.slice(16,20)}-${successor.slice(20)}`;
    const historicalAttemptToken = randomUUID();
    await scoped.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS SELECT * FROM public.sim_jobs`);
    await scoped.execute(sql`CREATE TEMP TABLE progressive_cfd_attempts ON COMMIT DROP AS
      SELECT * FROM public.progressive_cfd_attempts`);
    await scoped.execute(sql`INSERT INTO sim_jobs
      SELECT (jsonb_populate_record(NULL::pg_temp.sim_jobs,to_jsonb(job)||jsonb_build_object(
        'id',${historicalJobId}::uuid))).*
      FROM public.sim_jobs job WHERE job.id=${executionId}::uuid`);
    await scoped.execute(sql`INSERT INTO progressive_cfd_attempts
      SELECT (jsonb_populate_record(NULL::pg_temp.progressive_cfd_attempts,to_jsonb(attempt)||jsonb_build_object(
        'token',${historicalAttemptToken}::uuid,'sim_job_id',${historicalJobId}::uuid))).*
      FROM public.progressive_cfd_attempts attempt WHERE attempt.token=${sourceAttempt.token}::uuid`);
    await scoped.execute(sql`INSERT INTO sync_import_conflicts
      (data_type,natural_key,status,incoming_payload,artifact_manifest)
      VALUES
      ('polars',${`targeted-diagnostic-historical-${historicalJobId}`},'pending',
        ${JSON.stringify({ engineJobId: historicalJobId })}::jsonb,NULL),
      ('polars',${`targeted-diagnostic-archived-${executionId}`},'archived',
        ${JSON.stringify({ engineJobId: executionId })}::jsonb,NULL),
      ('sweeps',${`targeted-diagnostic-wrong-type-${executionId}`},'pending',
        ${JSON.stringify({ engineJobId: executionId })}::jsonb,NULL),
      ('polars',${`targeted-diagnostic-null-${executionId}`},'pending',
        ${JSON.stringify({ engineJobId: null,executionId: null })}::jsonb,
        ${JSON.stringify({ promiseId: null })}::jsonb)`);
    const state = await readTargetedDiagnosticState(scoped,executionId,false);
    const parentJob = state.jobs.find(job => job.id===executionId);
    const historicalJob = state.jobs.find(job => job.id===historicalJobId);
    expect(state.jobs.findIndex(job => job.id===historicalJobId)).toBeGreaterThan(0);
    expect(parentJob?.conflict).toBe(false);
    expect(historicalJob?.conflict).toBe(true);
    expect(state.jobs.filter(job => job.conflict)).toEqual([historicalJob]);
  });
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

async function mixedMaterialHardParent(db: DB, envelope: Envelope, terminal: "complete" | "partial" | "omitted" = "complete") {
  expect(envelope.scope.units.map(unit => unit.alpha).sort((a,b) => a-b)).toEqual([0,9]);
  expect(envelope.request.solver).toMatchObject({ flow_solver_family: "rhoSimpleFoam",rans_failure_policy: "abort_for_precalc" });
  const executionId = envelope.scope.executionId;
  const result = progressiveRemoteEvidenceResult(envelope);
  result.mesh_recovery_version = 3;
  const [revision] = await db.execute(sql`SELECT snapshot FROM simulation_preset_revisions
    WHERE id=(SELECT simulation_preset_revision_id FROM sim_jobs WHERE id=${executionId}::uuid)`);
  const polar = result.polars[0];
  polar.reynolds = Number((revision.snapshot as { derived: { reynolds: number } }).derived.reynolds);
  const base = polar.attempts![0];
  polar.points = [];
  polar.rans_precalc_promotion = null;
  polar.attempts = envelope.scope.units.map(unit => ({ ...base,aoa_deg: unit.alpha,case_slug: `mixed-diagnostic-${unit.alpha}`,
    fidelity: "rans" as const,cl: null,cd: null,cm: null,converged: false,unsteady: false,
    error: "Isolated authenticated mixed-sweep failure",
    failure_disposition: unit.alpha===0 ? "material_domain" as const : "hard_solver" as const,
    evidence_artifacts: [],solver_active_seconds: 7 }));
  const earlier: ProgressiveRemoteReport = {
    version: 1,solverId: envelope.solverId,promiseId: envelope.promiseId,executionId,
    assignmentSignature: envelope.contentSignature,sequence: 1,
    status: { job_id: executionId,state: "running",completed_cases: 2,total_cases: 2,engine: result.engine,
      solver_budget_progress: { version: 1,job_id: executionId,observed_at: new Date().toISOString(),
        cases: envelope.scope.units.map(unit => ({ chord: polar.chord,speed: polar.speed,aoa_deg: unit.alpha,
          solver_active_seconds: 7,limit_seconds: unit.activeBudgetSeconds,solver_running: false })) } },
    result,stopProof: null,
  };
  const final = structuredClone(earlier);
  final.sequence = 2;
  final.status.state = "completed";
  final.result!.state = "completed";
  if (terminal!=="complete") final.result!.polars[0].attempts = terminal==="partial"
    ? final.result!.polars[0].attempts!.filter(point => point.aoa_deg===0) : [];
  final.stopProof = { version: 1,job_id: executionId,execution_stopped: true,producer_stopped: true,
    namespace_verified: true,remaining: [],observed_at: new Date().toISOString(),error: null,
    fence: "terminal_result",ownership_basis: "recorded_execution_namespace" };
  await deliver(db,envelope,[earlier,final]);
  const receipts = await issueProgressiveRemoteDiagnosticReceipts(db,executionId);
  expect(receipts).toHaveLength(2);
  for (const receipt of receipts) {
    const source = progressiveReportedPointSources(earlier.result!).find(source => source.contentSignature===receipt.pointContentSignature)!;
    expect(receipt).toMatchObject({ sequence: 1,reportContentSignature: analysisContentHash(earlier),
      ...(source.point.aoa_deg===0 ? { version: 1 } : { version: 2,failureKind: "hard_solver" }) });
  }
  expect(await settleProgressiveRemoteJob(db,executionId)).toMatchObject({ kind: "settled" });
  expect(await db.execute(sql`SELECT active_seconds,outcome FROM progressive_cfd_attempts
    WHERE sim_job_id=${executionId}::uuid ORDER BY unit_id`)).toEqual([
    { active_seconds: 7,outcome: "failed" },{ active_seconds: 7,outcome: "failed" },
  ]);
  return { envelope,earlier,final,receipts,settled: true };
}

async function verifyMixedDiagnosticProofRefusals(db: DB, parent: Awaited<ReturnType<typeof mixedMaterialHardParent>>) {
  const { envelope } = parent;
  const hard = envelope.scope.units.find(unit => unit.alpha===9)!;
  const material = envelope.scope.units.find(unit => unit.alpha===0)!;
  const hardPoint = progressiveReportedPointSources(parent.earlier.result!).find(source => source.point.aoa_deg===9)!;
  for (const change of ["missing","failure kind","report identity"] as const)
    await rollback(db,`Restore mixed-sweep sibling receipt: ${change}`,async connection => {
      await shadow(connection,"progressive_remote_diagnostic_receipts");
      if (change==="missing") await connection.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts
        WHERE sim_job_id=${envelope.scope.executionId}::uuid AND point_content_signature=${hardPoint.contentSignature}`);
      else await connection.execute(sql`UPDATE progressive_remote_diagnostic_receipts
        SET receipt=jsonb_set(receipt,${change==="failure kind" ? "{failureKind}" : "{reportContentSignature}"}::text[],
          ${JSON.stringify(change==="failure kind" ? "infrastructure" : "0".repeat(64))}::jsonb)
        WHERE sim_job_id=${envelope.scope.executionId}::uuid AND point_content_signature=${hardPoint.contentSignature}`);
      await expectNoAdmission(connection,envelope);
    });
  const [plan] = (await plans(db,envelope)).filter(plan => plan.unit_id===hard.unitId);
  if (!plan) return;
  for (const change of [
    { name: "whole-sweep scope",value: sql`scope='original_sweep'` },
    { name: "failure kind",value: sql`reason='material_domain'` },
    { name: "parent execution",value: sql`parent_job_id=${randomUUID()}::uuid` },
    { name: "parent attempt",value: sql`parent_attempt_token=${material.token}::uuid` },
    { name: "point identity",value: sql`diagnostic_point_content_signature=${parent.receipts.find(receipt => receipt.version===1)!.pointContentSignature}` },
    { name: "proof signature",value: sql`diagnostic_signature=${"0".repeat(64)}` },
    { name: "full fidelity",value: sql`recipe=jsonb_set(recipe,'{uransFidelity}','"full"'::jsonb)` },
    { name: "Courant cap",value: sql`recipe=jsonb_set(recipe,'{solver,transientMaxCourant}',
      to_jsonb(COALESCE((recipe#>>'{solver,transientMaxCourant}')::numeric,0)+1))` },
  ]) await rollback(db,`Restore mixed-sweep sibling plan: ${change.name}`,async connection => {
    await shadow(connection,"progressive_cfd_recovery_plans");
    await connection.execute(sql`UPDATE progressive_cfd_recovery_plans SET ${change.value} WHERE id=${plan.id}::uuid`);
    await expectNoAdmission(connection,envelope);
  });
  await rollback(db,"Restore actually claimed hard-solver sibling",async connection => {
    await connection.execute(sql`UPDATE progressive_diagnostic_retry_reviews SET state='refused',reason='isolated claim guard'
      WHERE unit_id=${material.unitId}::uuid`);
    const leases = await claim(connection,envelope,true);
    expect(leases).toHaveLength(1);
    expect(leases[0]).toMatchObject({ id: hard.unitId,recoveryPlanId: plan.id });
    await expectNoAdmission(connection,envelope);
  });
}

async function verifyMixedMaterialHardDiagnosticSweep(db: DB, envelope: Envelope) {
  // Both page orders use genuine reports, receipts, requeue enrollment and the
  // existing worker. A targeted plan on the first page must not become a false
  // whole-sweep promotion on the next one.
  for (const firstAlpha of [0,9]) await rollback(db,`Restore mixed diagnostic page order: ${firstAlpha}`,async connection => {
    const originals = await connection.execute(sql`SELECT id,recipe,active_budget_seconds FROM progressive_cfd_units
      WHERE id IN (${unitIds(envelope)}) ORDER BY id`);
    const parent = await mixedMaterialHardParent(connection,envelope);
    await pending(connection,envelope,true);
    const reviews = await automaticReviews(connection,envelope);
    expect(reviews).toHaveLength(2);
    await connection.execute(sql`UPDATE progressive_diagnostic_retry_reviews SET next_review_at=clock_timestamp()-
      CASE WHEN unit_id=${envelope.scope.units.find(unit => unit.alpha===firstAlpha)!.unitId}::uuid
        THEN interval '2 seconds' ELSE interval '1 second' END WHERE parent_job_id=${envelope.scope.executionId}::uuid`);
    const before = await protectedState(connection,envelope);
    const operation = { simJobId: envelope.scope.executionId,mode: "dry-run" as const };
    expect(await recoverTargetedDiagnosticRetries(outerOperation(connection),operation)).toMatchObject({ eligible: 2,inserted: 0 });
    if (firstAlpha===9) await verifyMixedDiagnosticProofRefusals(connection,parent);
    await assertReviewExcludesClaims(connection,envelope);
    const trace: AutomaticReviewTrace = { transactions: 0,statements: [] };
    const reviewer = automaticReviewOperation(connection,trace);
    expect(await processDiagnosticRetryReviews(reviewer,1)).toEqual({ inspected: 1,inserted: 1,deferred: 0,stale: 0 });
    const first = await plans(connection,envelope);
    expect(first).toHaveLength(1);
    expect(first[0].unit_id).toBe(envelope.scope.units.find(unit => unit.alpha===firstAlpha)!.unitId);
    expect(await protectedState(connection,envelope)).toEqual(before);
    expect(await automaticReviews(connection,envelope)).toMatchObject([{ state: "pending" }]);
    expect(await recoverTargetedDiagnosticRetries(outerOperation(connection),operation)).toMatchObject({ eligible: 2,inserted: 0 });
    if (firstAlpha===9) await verifyMixedDiagnosticProofRefusals(connection,parent);
    await assertReviewExcludesClaims(connection,envelope);
    expect(await processDiagnosticRetryReviews(reviewer,1)).toEqual({ inspected: 1,inserted: 1,deferred: 0,stale: 0 });
    expect(await automaticReviews(connection,envelope)).toEqual([]);
    expect(await protectedState(connection,envelope)).toEqual(before);
    assertNoColdReviewLockReads(trace);
    const created = await plans(connection,envelope);
    expect(created).toHaveLength(2);
    const [stop] = await connection.execute(sql`SELECT proof,proof_signature FROM progressive_cfd_execution_stops
      WHERE sim_job_id=${envelope.scope.executionId}::uuid`);
    for (const failure of ["material_domain","hard_solver"] as const) {
      const units = envelope.scope.units.filter(unit => unit.alpha===(failure==="material_domain" ? 0 : 9));
      assertAuthenticAutomaticPlans(parent,created.filter(plan => plan.reason===failure),originals,stop,failure,units);
    }
    const replay = await recoverTargetedDiagnosticRetries(outerOperation(connection),operation);
    expect(await recoverTargetedDiagnosticRetries(outerOperation(connection),{ ...operation,mode: "apply",expectedSignature: replay.scopeSignature }))
      .toMatchObject({ eligible: 2,inserted: 0 });
    const claimed: number[] = [];
    for (let index=0;index<2;index+=1) {
      const leases = await claim(connection,envelope,true);
      expect(leases).toHaveLength(1);
      const lease = leases[0];
      claimed.push(lease.alpha);
      const plan = created.find(plan => plan.unit_id===lease.id)!;
      const original = originals.find(unit => unit.id===lease.id)!;
      expect(lease).toMatchObject({ recoveryPlanId: plan.id,recoveryParentJobId: envelope.scope.executionId,
        recipe: plan.recipe,remainingActiveSeconds: Number(original.active_budget_seconds)-7 });
      expect(await connection.execute(sql`SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units
        WHERE id=${lease.id}::uuid`)).toEqual([{ attempts: 2,active_seconds: 7,active_budget_seconds: original.active_budget_seconds }]);
      const composed = await compose(connection,envelope,leases);
      expect(composed.request.aoa?.angles).toEqual([lease.alpha]);
      expect(composed.request.solver).toMatchObject({ flow_solver_family: "rhoPimpleFoam",force_transient: true,
        rans_failure_policy: "continue",urans_fidelity: "precalc" });
      if (lease.alpha===0) expect(composed.request.solver).toMatchObject({ momentum_scheme: "upwind",transient_max_courant: 0.2 });
      for (const key of ["speeds","chord_lengths","fluid","flow_state","roughness"] as const)
        expect(composed.request[key],key).toEqual(envelope.request[key]);
      expect(composed.request.resources?.case_solver_budget_seconds).toBe(lease.remainingActiveSeconds);
    }
    expect(claimed.sort((a,b) => a-b)).toEqual([0,9]);
    expect(await claim(connection,envelope,true)).toEqual([]);
    expect(await connection.execute(sql`SELECT id,recipe,active_budget_seconds FROM progressive_cfd_units
      WHERE id IN (${unitIds(envelope)}) ORDER BY id`)).toEqual(originals);
    expect(await plans(connection,envelope)).toEqual(created);
    await assertNoDiagnosticPublication(connection,envelope);
  });
  for (const terminal of ["partial","omitted"] as const)
    await rollback(db,`Restore incomplete mixed original: ${terminal}`,async connection => {
      await mixedMaterialHardParent(connection,envelope,terminal);
      await pending(connection,envelope);
      await expectNoAdmission(connection,envelope);
      await assertNoDiagnosticPublication(connection,envelope);
    });
}

export async function verifyTargetedDiagnosticRefusal(
  db: DB,envelope: Envelope,options: { failure: Failure; originalSweep?: boolean; unstructured?: boolean; omitTerminal?: boolean },
) {
  if (options.originalSweep && envelope.request.solver?.flow_solver_family==="rhoSimpleFoam")
    await verifyMixedMaterialHardDiagnosticSweep(db,envelope);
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

const coldReportSql = /\b(?:resolve_progressive_report|progressive_report_(?:result_)?payloads)\b/;
const normalizedSql = (statement: string) => statement.toLowerCase().replace(/\s+/g, " ").trim();

// This pre-existing exclusion protects real physical evidence from the legacy
// stranded-attempt recovery. Permit only this exact guard, once in that query;
// every other resolver/payload read, including private-schema reads, still fails.
const legacyTerminalPhysicalEvidenceGuard = normalizedSql(`
  AND NOT EXISTS (
    SELECT 1
    FROM progressive_remote_dispatches dispatch
    JOIN LATERAL (
      SELECT report.sequence, report.content_signature, report.report, report.result_payload_hash
      FROM progressive_remote_reports report
      WHERE report.sim_job_id = dispatch.sim_job_id
      ORDER BY report.sequence DESC LIMIT 1
    ) latest ON true
    JOIN progressive_remote_report_inventories inventory
      ON inventory.sim_job_id = dispatch.sim_job_id
      AND inventory.sequence = latest.sequence
      AND inventory.report_content_signature = latest.content_signature
    JOIN progressive_remote_report_sources source
      ON source.sim_job_id = inventory.sim_job_id
      AND source.sequence = inventory.sequence
      AND source.aoa_deg = unit.aoa_deg
    WHERE dispatch.sim_job_id = job.id
      AND job.engine_job_id = dispatch.sim_job_id::text
      AND latest.report->>'assignmentSignature' = dispatch.content_signature
      AND latest.report#>>'{stopProof,execution_stopped}' = 'true'
      AND latest.report#>>'{status,state}' IN ('completed', 'failed', 'cancelled')
      AND latest.report#>>'{result,state}' IN ('completed', 'failed', 'cancelled')
      AND EXISTS (
        SELECT 1
        FROM jsonb_array_elements(public.resolve_progressive_report(latest.report, latest.result_payload_hash)#>'{result,polars}') polar(value)
        CROSS JOIN LATERAL jsonb_array_elements(
          coalesce(polar.value->'points', '[]'::jsonb)
          || coalesce(polar.value->'attempts', '[]'::jsonb)
        ) physical_point(value)
        WHERE (physical_point.value->>'aoa_deg')::double precision = source.aoa_deg
          AND physical_point.value->>'case_slug' IS NOT DISTINCT FROM source.case_slug
          AND (
            physical_point.value->>'cl' IS NOT NULL
            OR physical_point.value->>'cd' IS NOT NULL
            OR physical_point.value->>'cm' IS NOT NULL
            OR (
              jsonb_typeof(physical_point.value->'evidence_artifacts') = 'array'
              AND physical_point.value->'evidence_artifacts' <> '[]'::jsonb
            )
          )
      )
  )
`);

function assertNoColdRequeueReads(statements: readonly string[], terminal = false) {
  const normalized = statements.map(normalizedSql);
  const stranded = normalized.filter(statement => statement.startsWith("with stranded as materialized ("));
  expect(stranded, "only terminal recovery runs the original stranded-attempt query").toHaveLength(terminal ? 1 : 0);
  if (terminal) {
    expect(stranded[0], "retain the original exact physical-evidence exclusion").toContain(legacyTerminalPhysicalEvidenceGuard);
    expect(stranded[0]).toContain("for update of campaign, attempt, unit, job skip locked");
    expect(stranded[0]).toContain("update progressive_cfd_units unit set state = 'gap'");
  }
  expect(normalized.map(statement => terminal && statement === stranded[0]
    ? statement.replace(legacyTerminalPhysicalEvidenceGuard, "") : statement).join("\n"))
    .not.toMatch(coldReportSql);
}

async function assertMetadataOnlyReviewTrigger(db: DB) {
  // Proxy traces cannot see server-side trigger SQL. Inspect the installed
  // function attached to the real pending transition, not just migration text.
  const triggers = await db.execute(sql`SELECT trigger_row.tgenabled AS enabled,
      pg_get_triggerdef(trigger_row.oid) AS trigger_definition,
      pg_get_functiondef(trigger_row.tgfoid) AS function_definition
    FROM pg_trigger trigger_row
    WHERE trigger_row.tgrelid='public.progressive_cfd_units'::regclass
      AND trigger_row.tgname='progressive_diagnostic_retry_review_requeue' AND NOT trigger_row.tgisinternal`);
  expect(triggers).toHaveLength(1);
  expect(triggers[0].enabled).toBe("O");
  const trigger = normalizedSql(String(triggers[0].trigger_definition));
  expect(trigger).toMatch(/after update of state on (?:public\.)?progressive_cfd_units for each row when/);
  expect(trigger).toContain("old.state is distinct from new.state");
  expect(trigger).toMatch(/execute function (?:public\.)?record_progressive_diagnostic_retry_review\(\)/);
  const body = normalizedSql(String(triggers[0].function_definition));
  expect(body).toContain("insert into progressive_diagnostic_retry_reviews");
  expect(body).toContain("limit 4");
  expect(body).toContain("join progressive_remote_diagnostic_receipts");
  expect(body).toContain("join progressive_remote_report_sources");
  expect(body).not.toMatch(coldReportSql);
  expect(body).not.toMatch(/\bprogressive_(?:remote|worker)_reports\b/);
}

interface AutomaticReviewTrace {
  transactions: number;
  statements: string[];
  lockedStatements?: string[];
}

function assertNoColdReviewLockReads(trace: AutomaticReviewTrace) {
  expect(trace.lockedStatements?.length ?? 0, "observe the real admission-lock phase").toBeGreaterThan(0);
  expect(trace.lockedStatements!.join("\n")).not.toMatch(coldReportSql);
}

// Observe the real SQL and savepoints without substituting a response. The
// existing rollback fixture is the outer isolation boundary, not a product lock.
function automaticReviewOperation(
  db: DB,
  trace: AutomaticReviewTrace,
  beforeCommit?: (connection: DB) => Promise<void>,
  admissionHeld = false,
): DB {
  return new Proxy({} as DB, { get(_target, property) {
    if (property === "constructor") return Object;
    if (property === "execute") return (query: Parameters<DB["execute"]>[0]) => {
      const statement = (typeof query === "string" ? query : new PgDialect().sqlToQuery(query.getSQL()).sql).toLowerCase();
      trace.statements.push(statement);
      if (statement.includes("advisory") && statement.includes("progressive-cfd-admission")) admissionHeld = true;
      if (admissionHeld) (trace.lockedStatements ??= []).push(statement);
      return db.execute(query);
    };
    if (property === "transaction") return (run: (transaction: DB) => Promise<unknown>, config?: Parameters<DB["transaction"]>[1]) =>
      db.transaction(async transaction => {
        trace.transactions += 1;
        try {
          const connection = automaticReviewOperation(transaction as unknown as DB,trace,undefined,admissionHeld);
          const result = await run(connection);
          await beforeCommit?.(connection);
          return result;
        } finally {
          trace.transactions -= 1;
        }
      },config);
    const value = Reflect.get(db,property,db);
    return typeof value === "function" ? value.bind(db) : value;
  } });
}

async function automaticReviews(db: DB, envelope: Envelope) {
  return db.execute(sql`SELECT * FROM progressive_diagnostic_retry_reviews
    WHERE unit_id IN (${unitIds(envelope)}) ORDER BY unit_id`);
}

async function assertReviewExcludesClaims(db: DB, envelope: Envelope) {
  const before = await protectedState(db,envelope);
  expect(await claim(db,envelope,false,false),"local claim raced an unreviewed retry").toEqual([]);
  expect(await claim(db,envelope),"registered claim raced an unreviewed retry").toEqual([]);
  expect(await protectedState(db,envelope)).toEqual(before);
}

async function genuineAutomaticRequeue(
  db: DB,
  parent: Awaited<ReturnType<typeof diagnosticParent>>,
  path: "completion" | "terminal" | "never-started-settlement",
  terminalExecution: Envelope = parent.envelope,
) {
  const envelope = parent.envelope;
  await assertMetadataOnlyReviewTrigger(db);
  const trace: AutomaticReviewTrace = { transactions: 0,statements: [] };
  let observedPendingBeforeCommit = false;
  const pointIdentities = progressiveReportedPointSources(parent.earlier.result!);
  const operation = automaticReviewOperation(db,trace,async connection => {
    const states = await connection.execute(sql`SELECT state FROM progressive_cfd_units WHERE id IN (${unitIds(envelope)})`);
    if (!states.every(unit => unit.state === "pending")) return;
    observedPendingBeforeCommit = true;
    const reviews = await automaticReviews(connection,envelope);
    expect(reviews.map(review => review.unit_id).sort()).toEqual(envelope.scope.units.map(unit => unit.unitId).sort());
    for (const review of reviews) {
      const unit = envelope.scope.units.find(unit => unit.unitId === review.unit_id)!;
      const [latest] = await connection.execute(sql`SELECT token FROM progressive_cfd_attempts WHERE unit_id=${unit.unitId}::uuid
        ORDER BY started_at DESC,token DESC LIMIT 1`);
      const [version] = await connection.execute(sql`SELECT concat_ws(':',tableoid,xmin,ctid) AS identity
        FROM progressive_cfd_units WHERE id=${unit.unitId}::uuid`);
      expect(review).toMatchObject({ parent_job_id: envelope.scope.executionId,parent_attempt_token: unit.token,
        last_attempt_token: latest.token,unit_version: version.identity,state: "pending",review_attempts: 0,
        lease_token: null,lease_until: null,
        point_content_signature: pointIdentities.find(source => source.point.aoa_deg === unit.alpha)!.contentSignature });
    }
    expect(await plans(connection,envelope)).toEqual([]);
    // This runs inside the transaction performing the real pending transition.
    // A callback that enrolls after commit cannot satisfy this assertion.
    const claimsStart = trace.statements.length;
    const validations = validate.mock.calls.length;
    const hashes = pointSources.mock.calls.length;
    await assertReviewExcludesClaims(connection,envelope);
    assertNoColdRequeueReads(trace.statements.slice(claimsStart));
    expect(validate).toHaveBeenCalledTimes(validations);
    expect(pointSources).toHaveBeenCalledTimes(hashes);
  });
  const validate = vi.spyOn(reportProtocol,"validateProgressiveRemoteReport");
  const pointSources = vi.spyOn(reportProtocol,"progressiveReportedPointSources");
  try {
    if (path === "completion") await pending(operation,envelope,true);
    else if (path === "terminal") {
      await db.execute(sql`UPDATE sim_jobs SET "ingestedAt"=clock_timestamp()-interval '6 minutes'
        WHERE id=${terminalExecution.scope.executionId}::uuid`);
      expect(await retryTerminalProgressiveNoEvidenceGaps(operation)).toBe(envelope.scope.units.length);
    } else {
      // A genuine old backlog may have one later submission which never ran.
      // Start that submission before the new automatic review opportunity.
      await pending(db,envelope);
      const unstarted = await claim(db,envelope);
      expect(unstarted).toHaveLength(envelope.scope.units.length);
      const cancelled = await bindNext(db,envelope,unstarted);
      // Report authentication belongs to delivery, outside the pending update.
      validate.mockClear();
      pointSources.mockClear();
      await cancelNeverStarted(db,cancelled,operation,true);
    }
    expect(observedPendingBeforeCommit,"the actual pending transaction must enroll its review").toBe(true);
    if (path !== "never-started-settlement") {
      expect(validate,"requeue and claims must not validate full report bodies").not.toHaveBeenCalled();
      expect(pointSources,"requeue and claims must not hash full report bodies").not.toHaveBeenCalled();
      assertNoColdRequeueReads(trace.statements,path === "terminal");
    } else {
      // Never-started settlement also authenticates its delivered report. Its
      // pending UPDATE and installed enrollment trigger must remain metadata-only.
      const updates = trace.statements.filter(statement =>
        /^update progressive_cfd_units(?: as)?(?: unit)? set state =/.test(normalizedSql(statement)));
      expect(updates.length).toBeGreaterThan(0);
      assertNoColdRequeueReads(updates);
    }
  } finally {
    pointSources.mockRestore();
    validate.mockRestore();
  }
  expect(await automaticReviews(db,envelope)).toHaveLength(envelope.scope.units.length);
  const claims: AutomaticReviewTrace = { transactions: 0,statements: [] };
  await assertReviewExcludesClaims(automaticReviewOperation(db,claims),envelope);
  assertNoColdRequeueReads(claims.statements);
  assertNoColdReviewLockReads(claims);
}

export async function verifyDeferredTerminalDiagnosticRetryReview(db: DB, initial: Envelope) {
  await rollback(db,"Restore deferred raw-three terminal diagnostic retry",async connection => {
    const originals = await connection.execute(sql`SELECT id,recipe,active_budget_seconds FROM progressive_cfd_units
      WHERE id IN (${unitIds(initial)}) ORDER BY id`);
    const first = await diagnosticParent(connection,initial,"hard_solver");
    await pending(connection,first.envelope);
    const secondLeases = await claim(connection,first.envelope);
    expect(secondLeases).toHaveLength(initial.scope.units.length);
    const second = await diagnosticParent(connection,await bindNext(connection,first.envelope,secondLeases),"hard_solver");
    await pending(connection,second.envelope);
    const unstarted = await claim(connection,second.envelope);
    expect(unstarted).toHaveLength(initial.scope.units.length);
    for (const lease of [...secondLeases,...unstarted])
      expect(lease.recipe).toEqual(originals.find(unit => unit.id === lease.id)!.recipe);
    const cancelled = await bindNext(connection,second.envelope,unstarted);
    await cancelNeverStarted(connection,cancelled);
    for (const unit of initial.scope.units) {
      // Real delivery and settlement establish all three counted attempts. No
      // synthetic history, attempt-count edit or enlarged budget grants retry.
      expect(await connection.execute(sql`SELECT attempt.sim_job_id,attempt.outcome,attempt.active_seconds,
          stopped.proof->>'ownership_basis' AS ownership_basis
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_execution_stops stopped
          ON stopped.sim_job_id=attempt.sim_job_id
        WHERE attempt.unit_id=${unit.unitId}::uuid ORDER BY attempt.started_at,attempt.token`)).toEqual([
        { sim_job_id: first.envelope.scope.executionId,outcome: "failed",active_seconds: 7,ownership_basis: "recorded_execution_namespace" },
        { sim_job_id: second.envelope.scope.executionId,outcome: "failed",active_seconds: 7,ownership_basis: "recorded_execution_namespace" },
        { sim_job_id: cancelled.scope.executionId,outcome: "cancelled",active_seconds: 0,ownership_basis: "never_started_cancellation_fence" },
      ]);
    }
    const reason = "unstarted submission retry budget exhausted or history incomplete";
    expect(await connection.execute(sql`SELECT state,attempts,active_seconds,error,
        active_seconds<active_budget_seconds AS budget_available,retry_after IS NULL AS undated
      FROM progressive_cfd_units WHERE id IN (${unitIds(initial)}) ORDER BY id`))
      .toEqual(initial.scope.units.map(() => ({ state: "gap",attempts: 3,active_seconds: 14,error: reason,
        budget_available: true,undated: true })));
    const [started] = await connection.execute(sql`SELECT clock_timestamp()::text AS observed_at`);
    // The latest job is the proven cancellation, while the review must remain
    // pinned to the preceding signed physical failure and that exact history.
    await genuineAutomaticRequeue(connection,second,"terminal",cancelled);
    const reviews = await automaticReviews(connection,second.envelope);
    expect(await connection.execute(sql`SELECT unit.state,unit.attempts,unit.active_seconds,unit.error,
        unit.active_seconds<unit.active_budget_seconds AS budget_available,
        unit.retry_after>clock_timestamp() AS deferred,
        unit.retry_after>=${started.observed_at}::timestamptz+interval '5 minutes' AS full_delay,
        unit.retry_after<=clock_timestamp()+interval '5 minutes' AS bounded_delay,
        review.next_review_at>=unit.retry_after AS review_honors_delay
      FROM progressive_cfd_units unit JOIN progressive_diagnostic_retry_reviews review ON review.unit_id=unit.id
      WHERE unit.id IN (${unitIds(initial)}) ORDER BY unit.id`))
      .toEqual(initial.scope.units.map(() => ({ state: "pending",attempts: 3,active_seconds: 14,error: reason,
        budget_available: true,deferred: true,full_delay: true,bounded_delay: true,review_honors_delay: true })));
    const before = await protectedState(connection,second.envelope);
    const validate = vi.spyOn(reportProtocol,"validateProgressiveRemoteReport");
    try {
      expect(await processDiagnosticRetryReviews(outerOperation(connection),2))
        .toEqual({ inspected: 0,inserted: 0,deferred: 0,stale: 0 });
      expect(validate,"a future review must not authenticate or refuse its source early").not.toHaveBeenCalled();
    } finally {
      validate.mockRestore();
    }
    expect(await automaticReviews(connection,second.envelope)).toEqual(reviews);
    expect(await plans(connection,second.envelope)).toEqual([]);
    await assertReviewExcludesClaims(connection,second.envelope);
    expect(await protectedState(connection,second.envelope)).toEqual(before);
    expect(await connection.execute(sql`SELECT id,recipe,active_budget_seconds FROM progressive_cfd_units
      WHERE id IN (${unitIds(initial)}) ORDER BY id`)).toEqual(originals);
    await assertNoDiagnosticPublication(connection,second.envelope);
  });
}

function assertAuthenticAutomaticPlans(
  parent: Awaited<ReturnType<typeof diagnosticParent>>,
  created: Awaited<ReturnType<typeof plans>>,
  originals: Array<Record<string,unknown>>,
  stop: Record<string,any>,
  failure: "hard_solver" | "material_domain",
  selectedUnits = parent.envelope.scope.units,
) {
  const envelope = parent.envelope;
  expect(created.map(plan => plan.unit_id).sort()).toEqual(selectedUnits.map(unit => unit.unitId).sort());
  expect(stop.proof_signature).toBe(analysisContentHash(stop.proof));
  for (const plan of created) {
    const unit = envelope.scope.units.find(unit => unit.unitId === plan.unit_id)!;
    const recipe = originals.find(original => original.id === plan.unit_id)!.recipe as Record<string,unknown>;
    const source = progressiveReportedPointSources(parent.earlier.result!).find(source => source.point.aoa_deg === unit.alpha)!;
    const receipt = parent.receipts.find(receipt => receipt.pointContentSignature === source.contentSignature)!;
    expect(plan).toMatchObject({ ordinal: 1,parent_job_id: envelope.scope.executionId,parent_attempt_token: unit.token,
      scope: "targeted",reason: failure,diagnostic_attempt_id: null,diagnostic_point_content_signature: source.contentSignature });
    expect(receipt).toMatchObject({ version: failure === "material_domain" ? 1 : 2,
      ...(failure === "hard_solver" ? { failureKind: "hard_solver" } : {}) });
    expect(plan.diagnostic_signature).toBe(analysisContentHash({
      attemptToken: unit.token,executionId: envelope.scope.executionId,pointContentSignature: source.contentSignature,
      receiptSignature: analysisContentHash(receipt),failureKind: failure,recipe,
      reference: { kind: failure === "material_domain" ? "material_diagnostic" : "failure_diagnostic",failureKind: failure,
        executionId: envelope.scope.executionId,sequence: parent.earlier.sequence,reportContentSignature: analysisContentHash(parent.earlier),
        pointContentSignature: source.contentSignature,aoaDeg: unit.alpha,engineCaseSlug: source.point.case_slug ?? null },
      receipt,assignmentSignature: envelope.contentSignature,stopSignature: stop.proof_signature,
    }));
    expect(plan.recipe).toEqual(failure === "material_domain" ? progressiveMaterialDomainRecipe(recipe,2)
      : { ...progressiveUnsteadyRecipe(recipe,"hard_solver"),uransFidelity: "precalc" });
  }
}

export async function verifyAutomaticDiagnosticRetryReview(
  db: DB,
  initial: Envelope,
  options: { failure: "hard_solver" | "material_domain"; path: "completion" | "terminal" | "never-started-settlement";
    physicalFailures?: 2; bounded?: boolean },
) {
  await rollback(db,"Restore automatic diagnostic retry journey",async connection => {
    if (options.failure === "material_domain" && options.path === "completion")
      await verifyAutomaticDiagnosticSiblingDrift(connection,initial);
    const originals = await connection.execute(sql`SELECT id,recipe FROM progressive_cfd_units WHERE work_id IN
      (SELECT id FROM progressive_work WHERE generation_id=${initial.scope.generationId}::uuid) ORDER BY id`);
    let parent = await diagnosticParent(connection,initial,options.failure);
    if (options.physicalFailures === 2) {
      await pending(connection,parent.envelope);
      const retry = await claim(connection,parent.envelope);
      expect(retry).toHaveLength(initial.scope.units.length);
      for (const lease of retry) expect(lease.recipe).toEqual(originals.find(unit => unit.id === lease.id)!.recipe);
      parent = await diagnosticParent(connection,await bindNext(connection,parent.envelope,retry),options.failure);
    }
    const envelope = parent.envelope;
    await genuineAutomaticRequeue(connection,parent,options.path);
    const before = await protectedState(connection,envelope);
    const trace: AutomaticReviewTrace = { transactions: 0,statements: [] };
    const validateOriginal = reportProtocol.validateProgressiveRemoteReport;
    const validate = vi.spyOn(reportProtocol,"validateProgressiveRemoteReport").mockImplementation((...args) => {
      // Historical physical/no-start sources may authenticate concurrently;
      // another source's short SQL transaction is not this source's lock.
      if (!options.physicalFailures && options.path !== "never-started-settlement")
        expect(trace.transactions,"source authentication must precede every admission lock").toBe(0);
      return validateOriginal(...args);
    });
    try {
      const operation = automaticReviewOperation(serialReviewRoot(connection),trace);
      const reviewed = await processDiagnosticRetryReviews(operation,options.bounded ? 1 : 2);
      expect(reviewed).toMatchObject({ inserted: options.bounded ? 1 : envelope.scope.units.length,deferred: 0,stale: 0 });
      expect(reviewed.inspected).toBeGreaterThan(0);
      expect(reviewed.inspected).toBeLessThanOrEqual(options.bounded ? 1 : 2);
      if (options.bounded) {
        expect(envelope.scope.units).toHaveLength(2);
        expect(await plans(connection,envelope)).toHaveLength(1);
        const remaining = await automaticReviews(connection,envelope);
        expect(remaining).toHaveLength(1);
        expect(remaining[0]).toMatchObject({ parent_job_id: envelope.scope.executionId,state: "pending" });
        // A registered worker must not compose the reviewed sibling while its
        // exact parent still has a pending review on the next bounded page.
        await assertReviewExcludesClaims(connection,envelope);
        expect(await claim(connection,envelope,true)).toEqual([]);
        for (const waiting of ["leased","deferred"] as const)
          await rollback(connection,`Restore ${waiting} sibling review`,async scoped => {
            await scoped.execute(sql`UPDATE progressive_diagnostic_retry_reviews
              SET lease_token=${waiting === "leased" ? randomUUID() : null}::uuid,
                lease_until=CASE WHEN ${waiting === "leased"} THEN clock_timestamp()+interval '60 seconds' ELSE NULL END,
                next_review_at=clock_timestamp()+interval '5 minutes'
              WHERE unit_id=${remaining[0].unit_id}::uuid`);
            await assertReviewExcludesClaims(scoped,envelope);
            expect(await claim(scoped,envelope,true),waiting).toEqual([]);
          });
        // Refusing one sibling keeps that unit fenced without preventing the
        // already authenticated sibling from using its own immutable plan.
        await rollback(connection,"Restore refused sibling review",async scoped => {
          await scoped.execute(sql`UPDATE progressive_diagnostic_retry_reviews SET state='refused',reason='isolated sibling refusal'
            WHERE unit_id=${remaining[0].unit_id}::uuid`);
          const beforeRefused = await scoped.execute(sql`SELECT to_jsonb(unit) AS unit FROM progressive_cfd_units unit
            WHERE id=${remaining[0].unit_id}::uuid`);
          const admitted = await claim(scoped,envelope,true);
          const [planned] = await plans(scoped,envelope);
          expect(admitted).toHaveLength(1);
          expect(admitted[0]).toMatchObject({ id: planned.unit_id,recoveryPlanId: planned.id,
            recoveryParentJobId: envelope.scope.executionId,recipe: planned.recipe });
          expect(admitted[0].id).not.toBe(remaining[0].unit_id);
          expect(await scoped.execute(sql`SELECT to_jsonb(unit) AS unit FROM progressive_cfd_units unit
            WHERE id=${remaining[0].unit_id}::uuid`)).toEqual(beforeRefused);
          expect(await automaticReviews(scoped,envelope)).toMatchObject([{ unit_id: remaining[0].unit_id,state: "refused" }]);
        });
        expect(await automaticReviews(connection,envelope)).toEqual(remaining);
        expect(await processDiagnosticRetryReviews(operation,1)).toEqual({ inspected: 1,inserted: 1,deferred: 0,stale: 0 });
      }
      expect(validate,"automatic selection must authenticate the real source").toHaveBeenCalled();
      assertNoColdReviewLockReads(trace);
    } finally {
      validate.mockRestore();
    }
    expect(await protectedState(connection,envelope),"selection may append only its immutable plan").toEqual(before);
    const created = await plans(connection,envelope);
    const [stop] = await connection.execute(sql`SELECT proof,proof_signature FROM progressive_cfd_execution_stops
      WHERE sim_job_id=${envelope.scope.executionId}::uuid`);
    assertAuthenticAutomaticPlans(parent,created,originals,stop,options.failure);
    expect(await processDiagnosticRetryReviews(outerOperation(connection),2)).toEqual({ inspected: 0,inserted: 0,deferred: 0,stale: 0 });
    expect(await plans(connection,envelope)).toEqual(created);
    expect(await protectedState(connection,envelope)).toEqual(before);
    await expect(connection.transaction(async transaction => {
      await transaction.execute(sql`UPDATE progressive_cfd_recovery_plans SET diagnostic_signature=${"0".repeat(64)}
        WHERE unit_id IN (${unitIds(envelope)})`);
    })).rejects.toThrow(/immutable/i);
    expect(await plans(connection,envelope)).toEqual(created);
    const leases = await claim(connection,envelope,true);
    expect(leases).toHaveLength(envelope.scope.units.length);
    for (const lease of leases) {
      const plan = created.find(plan => plan.unit_id === lease.id)!;
      expect(lease).toMatchObject({ recoveryPlanId: plan.id,recoveryParentJobId: envelope.scope.executionId,recipe: plan.recipe });
      const [unit] = await connection.execute(sql`SELECT active_seconds,active_budget_seconds,attempts FROM progressive_cfd_units
        WHERE id=${lease.id}::uuid`);
      const charged = 7*(options.physicalFailures ?? 1);
      expect(Number(unit.active_seconds)).toBe(charged);
      expect(unit.attempts).toBe(options.path === "never-started-settlement" || options.physicalFailures === 2 ? 3 : 2);
      expect(lease.remainingActiveSeconds).toBe(Number(unit.active_budget_seconds)-charged);
    }
    const composed = await compose(connection,envelope,leases);
    expect(await connection.execute(sql`SELECT parent_job_id FROM sim_jobs WHERE id=${composed.jobId}::uuid`))
      .toEqual([{ parent_job_id: envelope.scope.executionId }]);
    expect(composed.request.aoa?.angles).toEqual(envelope.scope.units.map(unit => unit.alpha).sort((a,b) => a-b));
    expect(composed.request.solver).toMatchObject({
      flow_solver_family: envelope.request.solver!.flow_solver_family === "simpleFoam" ? "pimpleFoam" : "rhoPimpleFoam",
      force_transient: true,rans_failure_policy: "continue",urans_fidelity: "precalc",
    });
    for (const key of ["speeds","chord_lengths","fluid","flow_state","roughness"] as const)
      expect(composed.request[key],key).toEqual(envelope.request[key]);
    expect(composed.request.resources?.case_solver_budget_seconds).toBe(leases[0].remainingActiveSeconds);
    expect(await connection.execute(sql`SELECT id,recipe FROM progressive_cfd_units WHERE work_id IN
      (SELECT id FROM progressive_work WHERE generation_id=${envelope.scope.generationId}::uuid) ORDER BY id`)).toEqual(originals);
    expect(await plans(connection,envelope)).toEqual(created);
    await assertNoDiagnosticPublication(connection,envelope);
  });
}

export async function verifyAutomaticDiagnosticReviewRefusals(db: DB, envelope: Envelope) {
  await rollback(db,"Restore automatic diagnostic review refusals",async connection => {
    const parent = await diagnosticParent(connection,envelope,"hard_solver");
    await genuineAutomaticRequeue(connection,parent,"completion");
    const guards: Array<[string,(connection: DB) => Promise<unknown>]> = [
      ["missing stop proof",connection => connection.execute(sql`DELETE FROM progressive_cfd_execution_stops
        WHERE sim_job_id=${envelope.scope.executionId}::uuid`)],
      ["missing authentic receipt",async connection => {
        await shadow(connection,"progressive_remote_diagnostic_receipts");
        await connection.execute(sql`DELETE FROM progressive_remote_diagnostic_receipts WHERE sim_job_id=${envelope.scope.executionId}::uuid`);
      }],
      ["changed source bytes",async connection => {
        await shadow(connection,"progressive_remote_reports");
        await connection.execute(sql`UPDATE progressive_remote_reports SET report=jsonb_set(report,'{status,message}','"changed"'::jsonb)
          WHERE sim_job_id=${envelope.scope.executionId}::uuid AND sequence=1`);
      }],
      ["stale unit identity",connection => connection.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_seconds+1
        WHERE id=${envelope.scope.units[0].unitId}::uuid`)],
      ["new lease owner",connection => connection.execute(sql`UPDATE progressive_cfd_units SET lease_owner='new-diagnostic-owner'
        WHERE id=${envelope.scope.units[0].unitId}::uuid`)],
      ["deferred unit",connection => connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour'
        WHERE id IN (${unitIds(envelope)})`)],
      ["exhausted time grant",connection => connection.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds
        WHERE id IN (${unitIds(envelope)})`)],
      ["incomplete counted history",connection => connection.execute(sql`UPDATE progressive_cfd_units SET attempts=attempts+1
        WHERE id IN (${unitIds(envelope)})`)],
      ["cancelled generation",connection => connection.execute(sql`UPDATE progressive_generations SET status='cancelled'
        WHERE id=${envelope.scope.generationId}::uuid`)],
      ["obsolete epoch",connection => connection.execute(sql`UPDATE calculation_epochs SET current=false WHERE id=${envelope.scope.epochId}::uuid`)],
      ["replaced plan",connection => connection.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=NULL
        WHERE id=(SELECT campaign_id FROM sim_jobs WHERE id=${envelope.scope.executionId}::uuid)`)],
      ["accepted physical history",async connection => {
        await shadow(connection,"result_attempts");
        for (const unit of envelope.scope.units) await connection.execute(sql`INSERT INTO result_attempts
          (id,sim_job_id,engine_job_id,aoa_deg,status,valid_for_polar,converged)
          VALUES(${randomUUID()}::uuid,${envelope.scope.executionId}::uuid,${envelope.scope.executionId},${unit.alpha},'done',true,true)`);
      }],
    ];
    for (const [label,mutate] of guards) await rollback(connection,`Restore automatic refusal: ${label}`,async scoped => {
      await mutate(scoped);
      const before = await protectedState(scoped,envelope);
      const result = await processDiagnosticRetryReviews(outerOperation(scoped),2);
      expect(result,label).toMatchObject({ inserted: 0,deferred: 0 });
      expect(result.stale,label).toBeGreaterThan(0);
      expect(await plans(scoped,envelope),label).toEqual([]);
      expect(await protectedState(scoped,envelope),label).toEqual(before);
      const refused = await automaticReviews(scoped,envelope);
      expect(refused.length,label).toBeGreaterThan(0);
      for (const review of refused) expect(review,label).toMatchObject({ state: "refused",reason: expect.any(String),
        lease_token: null,lease_until: null });
      // Missing/changed proof cannot release an otherwise current pending unit.
      if (/missing|source bytes|stale unit identity/.test(label)) await assertReviewExcludesClaims(scoped,envelope);
      expect(await processDiagnosticRetryReviews(outerOperation(scoped),2),label)
        .toEqual({ inspected: 0,inserted: 0,deferred: 0,stale: 0 });
      if (label !== "accepted physical history") await assertNoDiagnosticPublication(scoped,envelope);
    });
  });
}

export async function verifyAutomaticDiagnosticReviewDeferral(
  db: DB,blocked: Envelope,independent: Envelope,failureMode: "slow" | "unknown" = "slow",
) {
  await rollback(db,"Restore independent automatic diagnostic reviews",async connection => {
    for (const key of ["solverId","promiseId"] as const)
      expect(independent[key],key).not.toBe(blocked[key]);
    for (const key of ["executionId","generationId"] as const)
      expect(independent.scope[key],key).not.toBe(blocked.scope[key]);
    expect(independent.scope.units.some(unit => blocked.scope.units.some(other => other.unitId === unit.unitId))).toBe(false);
    const originals = await connection.execute(sql`SELECT id,recipe,active_budget_seconds FROM progressive_cfd_units
      WHERE id IN (${unitIds(independent)}) ORDER BY id`);
    const [identity] = await connection.execute(sql`SELECT blocked.id<>independent.id AS distinct_target,
      blocked.physical->'flow'->'speedMps'<>independent.physical->'flow'->'speedMps' AS distinct_speed
      FROM polar_analysis_targets blocked CROSS JOIN polar_analysis_targets independent
      WHERE blocked.id=${blocked.scope.targetId} AND independent.id=${independent.scope.targetId}`);
    expect(identity).toEqual({ distinct_target: true,distinct_speed: true });
    const unavailable = await diagnosticParent(connection,blocked,"hard_solver");
    const healthy = await diagnosticParent(connection,independent,"hard_solver");
    await genuineAutomaticRequeue(connection,unavailable,"completion");
    await genuineAutomaticRequeue(connection,healthy,"completion");
    await shadow(connection,"progressive_remote_reports");
    const reports = await connection.execute(sql`SELECT sequence FROM progressive_remote_reports
      WHERE sim_job_id=${blocked.scope.executionId}::uuid ORDER BY sequence`);
    const texts = new Map<number,string>();
    for (const report of reports) {
      const archived = await archiveReportFixture(connection,"remote",blocked.scope.executionId,Number(report.sequence));
      texts.set(Number(report.sequence),archived.text);
    }
    const beforeBlocked = await protectedState(connection,blocked);
    const beforeHealthy = await protectedState(connection,independent);
    const trace: AutomaticReviewTrace = { transactions: 0,statements: [] };
    const read = vi.fn(async (identity: { executionId: string; signal: AbortSignal },readerDb: DB): Promise<string> => {
      expect(is(readerDb,PgTransaction),"a cold transport must receive the unlocked root").toBe(false);
      expect(identity.executionId).toBe(blocked.scope.executionId);
      if (failureMode === "unknown") throw new Error("Unclassified fixture archive transport failure");
      // A slow transport, not connection-refused, proves the real reader's
      // finite deadline. The other job must progress in the same bounded pass.
      return new Promise<string>((_resolve,reject) => {
        if (identity.signal.aborted) reject(identity.signal.reason);
        else identity.signal.addEventListener("abort",() => reject(identity.signal.reason),{ once: true });
      });
    });
    installProgressiveReportArchiveReader({ read },{ timeoutMs: 25 });
    try {
      const result = await processDiagnosticRetryReviews(automaticReviewOperation(serialReviewRoot(connection),trace),2);
      expect(result).toEqual({ inspected: blocked.scope.units.length+independent.scope.units.length,
        inserted: independent.scope.units.length,deferred: 1,stale: 0 });
      expect(read).toHaveBeenCalled();
      assertNoColdReviewLockReads(trace);
      expect(await plans(connection,blocked)).toEqual([]);
      const independentPlans = await plans(connection,independent);
      expect(independentPlans).toHaveLength(independent.scope.units.length);
      const [stop] = await connection.execute(sql`SELECT proof,proof_signature FROM progressive_cfd_execution_stops
        WHERE sim_job_id=${independent.scope.executionId}::uuid`);
      assertAuthenticAutomaticPlans(healthy,independentPlans,originals,stop,"hard_solver");
      expect(await automaticReviews(connection,independent)).toEqual([]);
      expect(await protectedState(connection,blocked)).toEqual(beforeBlocked);
      expect(await protectedState(connection,independent)).toEqual(beforeHealthy);
      const blockedReviews = await automaticReviews(connection,blocked);
      expect(blockedReviews).toHaveLength(blocked.scope.units.length);
      const [review] = blockedReviews;
      expect(review).toMatchObject({ state: "pending",review_attempts: 1,lease_token: null,lease_until: null,reason: expect.any(String) });
      const [backoff] = await connection.execute(sql`SELECT next_review_at>clock_timestamp() AS future,
        next_review_at<=clock_timestamp()+interval '1 hour' AS bounded
        FROM progressive_diagnostic_retry_reviews WHERE unit_id=${blocked.scope.units[0].unitId}::uuid`);
      expect(backoff).toEqual({ future: true,bounded: true });
      await assertReviewExcludesClaims(connection,blocked);
      const reads = read.mock.calls.length;
      expect(await processDiagnosticRetryReviews(outerOperation(connection),2)).toEqual({ inspected: 0,inserted: 0,deferred: 0,stale: 0 });
      expect(read).toHaveBeenCalledTimes(reads);
      // A fresh worker pass honors the persisted backoff, while ordinary
      // registered admission consumes the independent authenticated plan.
      const leases = await claim(connection,independent,true);
      expect(leases).toHaveLength(independent.scope.units.length);
      expect(leases.map(lease => lease.id).sort()).toEqual(independent.scope.units.map(unit => unit.unitId).sort());
      for (const lease of leases) {
        const plan = independentPlans.find(plan => plan.unit_id === lease.id)!;
        expect(lease).toMatchObject({ targetId: independent.scope.targetId,generationId: independent.scope.generationId,
          recoveryPlanId: plan.id,recoveryParentJobId: independent.scope.executionId,recipe: plan.recipe });
        const [unit] = await connection.execute(sql`SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units
          WHERE id=${lease.id}::uuid`);
        expect(unit.attempts).toBe(2);
        expect(Number(unit.active_seconds)).toBe(7);
        expect(unit.active_budget_seconds).toEqual(originals.find(original => original.id === lease.id)!.active_budget_seconds);
        expect(lease.remainingActiveSeconds).toBe(Number(unit.active_budget_seconds)-7);
      }
      expect(read).toHaveBeenCalledTimes(reads);
      expect(await automaticReviews(connection,blocked)).toEqual(blockedReviews);
      if (failureMode === "slow") {
        // Four prior identical timeout attempts opt this one parent into the
        // bounded 40-second lane. The first cold read deliberately takes 16s:
        // the ordinary 15s deadline would defer it again, while the slow lane
        // must finish and preserve the exact final compare.
        await connection.execute(sql`UPDATE progressive_diagnostic_retry_reviews
          SET review_attempts=4,reason='The operation was aborted due to timeout',
            next_review_at=clock_timestamp()-interval '1 second'
          WHERE parent_job_id=${blocked.scope.executionId}::uuid`);
        installProgressiveReportArchiveReader(null);
        let coldReads = 0;
        const slowRead = vi.fn(async (identity: { sequence: number; signal: AbortSignal }): Promise<string> => {
          if (coldReads++ === 0) await new Promise<void>((resolve,reject) => {
            const abort = () => { clearTimeout(timer); reject(identity.signal.reason); };
            const timer = setTimeout(() => {
              identity.signal.removeEventListener("abort",abort);
              resolve();
            },16_000);
            identity.signal.addEventListener("abort",abort,{ once:true });
            if (identity.signal.aborted) abort();
          });
          return texts.get(identity.sequence)!;
        });
        installProgressiveReportArchiveReader({ read:slowRead },{ timeoutMs:25_000 });
        const slowResult = await processDiagnosticRetryReviews(automaticReviewOperation(serialReviewRoot(connection),trace),2);
        expect(slowResult).toEqual({
          inspected:blocked.scope.units.length,inserted:blocked.scope.units.length,deferred:0,stale:0,
        });
        expect(slowRead).toHaveBeenCalled();
        expect(await automaticReviews(connection,blocked)).toEqual([]);
        expect(await plans(connection,blocked)).toHaveLength(blocked.scope.units.length);
      }
      if (failureMode !== "slow") expect(await plans(connection,blocked)).toEqual([]);
      expect(await protectedState(connection,blocked)).toEqual(beforeBlocked);
      await assertNoDiagnosticPublication(connection,blocked);
      await assertNoDiagnosticPublication(connection,independent);
    } finally {
      installProgressiveReportArchiveReader(null);
    }
  });
}

export async function verifyAutomaticDiagnosticReviewPreparationRace(db: DB, envelope: Envelope) {
  await rollback(db,"Restore changed automatic review during cold preparation",async connection => {
    const parent = await diagnosticParent(connection,envelope,"hard_solver");
    await genuineAutomaticRequeue(connection,parent,"completion");
    await shadow(connection,"progressive_remote_reports");
    const text = new Map<number,string>();
    for (const sequence of [1,2]) text.set(sequence,(await archiveReportFixture(connection,"remote",envelope.scope.executionId,sequence)).text);
    for (const change of ["unit owner","review identity"] as const)
      await rollback(connection,`Restore automatic preparation race: ${change}`,async scoped => {
        let changed = false;
        let replacementReviews: Awaited<ReturnType<typeof automaticReviews>> | undefined;
        const before = await protectedState(scoped,envelope);
        const trace: AutomaticReviewTrace = { transactions: 0,statements: [] };
        const read = vi.fn(async (identity: { executionId: string; sequence: number }) => {
          expect(trace.transactions).toBe(0);
          expect(identity.executionId).toBe(envelope.scope.executionId);
          if (!changed) {
            changed = true;
            if (change === "unit owner") await scoped.execute(sql`UPDATE progressive_cfd_units
              SET lease_owner='won-during-diagnostic-preparation' WHERE id=${envelope.scope.units[0].unitId}::uuid`);
            else {
              await scoped.execute(sql`UPDATE progressive_diagnostic_retry_reviews SET review_id=${randomUUID()}::uuid
                WHERE unit_id=${envelope.scope.units[0].unitId}::uuid`);
              replacementReviews = await automaticReviews(scoped,envelope);
            }
          }
          return text.get(identity.sequence)!;
        });
        installProgressiveReportArchiveReader({ read });
        try {
          const result = await processDiagnosticRetryReviews(automaticReviewOperation(scoped,trace),2);
          expect(changed,"the race must occur during real authenticated source preparation").toBe(true);
          assertNoColdReviewLockReads(trace);
          expect(result).toMatchObject({ inserted: 0,deferred: 0 });
          expect(result.stale).toBeGreaterThan(0);
          expect(await plans(scoped,envelope)).toEqual([]);
          if (change === "unit owner") {
            expect(await scoped.execute(sql`SELECT lease_owner FROM progressive_cfd_units
              WHERE id=${envelope.scope.units[0].unitId}::uuid`)).toEqual([{ lease_owner: "won-during-diagnostic-preparation" }]);
            for (const review of await automaticReviews(scoped,envelope))
              expect(review).toMatchObject({ state: "refused",lease_token: null,lease_until: null,reason: expect.any(String) });
          } else {
            expect(await protectedState(scoped,envelope)).toEqual(before);
            expect(replacementReviews).toBeDefined();
            expect(await automaticReviews(scoped,envelope),"an old lease must not clear or refuse a replacement review identity")
              .toEqual(replacementReviews);
          }
          await assertReviewExcludesClaims(scoped,envelope);
          await assertNoDiagnosticPublication(scoped,envelope);
        } finally {
          installProgressiveReportArchiveReader(null);
        }
      });
  });
}

async function verifyAutomaticDiagnosticSiblingDrift(db: DB, envelope: Envelope) {
  await rollback(db,"Restore genuine infrastructure sibling drift",async connection => {
    expect(envelope.scope.units).toHaveLength(2);
    const [material,infrastructure] = envelope.scope.units;
    const originals = await connection.execute(sql`SELECT id,recipe,active_budget_seconds FROM progressive_cfd_units
      WHERE id IN (${unitIds(envelope)}) ORDER BY id`);
    const parent = await diagnosticParent(connection,envelope,"material_domain",{ infrastructureSibling: true });
    await pending(connection,envelope,true);
    const initialReviews = await automaticReviews(connection,envelope);
    expect(initialReviews).toHaveLength(1);
    const [initialReview] = initialReviews;
    expect(initialReview).toMatchObject({ unit_id: material.unitId,parent_job_id: envelope.scope.executionId,
      state: "pending",review_attempts: 0,lease_token: null,lease_until: null });
    await shadow(connection,"progressive_remote_reports");
    const texts = new Map<number,string>();
    for (const sequence of [1,2]) texts.set(sequence,(await archiveReportFixture(connection,"remote",envelope.scope.executionId,sequence)).text);
    const trace: AutomaticReviewTrace = { transactions: 0,statements: [] };
    let sibling: ProgressiveCfdLease | undefined;
    let drifted: Awaited<ReturnType<typeof protectedState>> | undefined;
    const read = vi.fn(async (identity: { executionId: string; sequence: number },readerDb: DB) => {
      expect(is(readerDb,PgTransaction),"sibling drift must happen during unlocked archive preparation").toBe(false);
      expect(trace.transactions).toBe(0);
      expect(identity.executionId).toBe(envelope.scope.executionId);
      if (!sibling) {
        const [leasedReview] = await automaticReviews(connection,envelope);
        expect(leasedReview).toMatchObject({ review_id: initialReview.review_id,state: "pending",
          lease_token: expect.any(String),review_attempts: 1 });
        // Use the ordinary registered claim, with real signed infrastructure
        // history. The material unit's exact pending review remains its fence.
        const admitted = await claim(connection,envelope);
        expect(admitted).toHaveLength(1);
        [sibling] = admitted;
        expect(sibling).toMatchObject({ id: infrastructure.unitId,recoveryPlanId: null,
          recipe: originals.find(unit => unit.id===infrastructure.unitId)!.recipe });
        drifted = await protectedState(connection,envelope);
      }
      return texts.get(identity.sequence)!;
    });
    installProgressiveReportArchiveReader({ read });
    try {
      const operation = automaticReviewOperation(serialReviewRoot(connection),trace);
      expect(await processDiagnosticRetryReviews(operation,1)).toEqual({ inspected: 1,inserted: 0,deferred: 1,stale: 0 });
      expect(sibling,"a real sibling claim must invalidate the prepared parent snapshot").toBeTruthy();
      expect(await plans(connection,envelope)).toEqual([]);
      expect(await protectedState(connection,envelope)).toEqual(drifted);
      const deferred = await automaticReviews(connection,envelope);
      expect(deferred).toHaveLength(1);
      expect(deferred[0]).toMatchObject({ unit_id: initialReview.unit_id,review_id: initialReview.review_id,
        parent_attempt_token: initialReview.parent_attempt_token,parent_job_id: initialReview.parent_job_id,
        last_attempt_token: initialReview.last_attempt_token,point_content_signature: initialReview.point_content_signature,
        unit_version: initialReview.unit_version,requeued_at: initialReview.requeued_at,
        state: "pending",review_attempts: 1,lease_token: null,lease_until: null,reason: expect.any(String) });
      const [backoff] = await connection.execute(sql`SELECT next_review_at>clock_timestamp() AS future,
        next_review_at<=clock_timestamp()+interval '30 seconds' AS bounded
        FROM progressive_diagnostic_retry_reviews WHERE unit_id=${material.unitId}::uuid`);
      expect(backoff).toEqual({ future: true,bounded: true });
      await assertReviewExcludesClaims(connection,envelope);
      const reads = read.mock.calls.length;
      expect(await processDiagnosticRetryReviews(operation,1)).toEqual({ inspected: 0,inserted: 0,deferred: 0,stale: 0 });
      expect(read).toHaveBeenCalledTimes(reads);
      expect(await automaticReviews(connection,envelope)).toEqual(deferred);
      // Advance only the disposable fixture's persisted due time. Reuse the
      // same reviewer so a stale cached preparation cannot pass this control.
      await connection.execute(sql`UPDATE progressive_diagnostic_retry_reviews SET next_review_at=clock_timestamp()-interval '1 second'
        WHERE unit_id=${material.unitId}::uuid AND review_id=${initialReview.review_id}::uuid`);
      expect(await processDiagnosticRetryReviews(operation,1)).toEqual({ inspected: 1,inserted: 1,deferred: 0,stale: 0 });
      expect(read.mock.calls.length,"retry must authenticate a fresh source outside locks").toBeGreaterThan(reads);
      assertNoColdReviewLockReads(trace);
      const created = await plans(connection,envelope);
      const [stop] = await connection.execute(sql`SELECT proof,proof_signature FROM progressive_cfd_execution_stops
        WHERE sim_job_id=${envelope.scope.executionId}::uuid`);
      assertAuthenticAutomaticPlans(parent,created,originals,stop,"material_domain",[material]);
      expect(await automaticReviews(connection,envelope)).toEqual([]);
      expect(await protectedState(connection,envelope)).toEqual(drifted);
      const admitted = await claim(connection,envelope,true);
      expect(admitted).toHaveLength(1);
      expect(admitted[0]).toMatchObject({ id: material.unitId,recoveryPlanId: created[0].id,
        recoveryParentJobId: envelope.scope.executionId,recipe: created[0].recipe });
      for (const unit of envelope.scope.units) {
        const [current] = await connection.execute(sql`SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units
          WHERE id=${unit.unitId}::uuid`);
        expect(current).toEqual({ attempts: 2,active_seconds: 7,
          active_budget_seconds: originals.find(original => original.id===unit.unitId)!.active_budget_seconds });
      }
      const composed = await compose(connection,envelope,admitted);
      expect(composed.request.aoa?.angles).toEqual([material.alpha]);
      expect(composed.request.solver).toMatchObject({ flow_solver_family: "rhoPimpleFoam",force_transient: true,
        rans_failure_policy: "continue",urans_fidelity: "precalc" });
      expect(await connection.execute(sql`SELECT id,recipe,active_budget_seconds FROM progressive_cfd_units
        WHERE id IN (${unitIds(envelope)}) ORDER BY id`)).toEqual(originals);
      await assertNoDiagnosticPublication(connection,envelope);
    } finally {
      installProgressiveReportArchiveReader(null);
    }
  });
}

// A rollback fixture has one physical PostgreSQL connection. Serialize only
// its SQL transactions so concurrent product passes cannot overlap savepoints;
// source preparation and worker passes still overlap through the real leases.
function serialReviewRoot(db: DB): DB {
  let tail = Promise.resolve();
  return new Proxy({} as DB, { get(_target,property) {
    if (property === "constructor") return Object;
    if (property === "transaction") return (run: (transaction: DB) => Promise<unknown>,config?: Parameters<DB["transaction"]>[1]) => {
      const result = tail.then(() => db.transaction(transaction => run(transaction as unknown as DB),config));
      tail = result.then(() => undefined,() => undefined);
      return result;
    };
    const value = Reflect.get(db,property,db);
    return typeof value === "function" ? value.bind(db) : value;
  } });
}

export async function verifyConcurrentAutomaticDiagnosticReviews(db: DB,envelope: Envelope) {
  await rollback(db,"Restore overlapping automatic diagnostic review passes",async connection => {
    const parent = await diagnosticParent(connection,envelope,"hard_solver");
    await genuineAutomaticRequeue(connection,parent,"completion");
    await shadow(connection,"progressive_remote_reports");
    const texts = new Map<number,string>();
    for (const sequence of [1,2]) texts.set(sequence,(await archiveReportFixture(connection,"remote",envelope.scope.executionId,sequence)).text);
    const before = await protectedState(connection,envelope);
    let sourceStarted!: () => void;
    const started = new Promise<void>(resolve => { sourceStarted=resolve; });
    let resumeSource!: () => void;
    const resume = new Promise<void>(resolve => { resumeSource=resolve; });
    const read = vi.fn(async (identity: { executionId: string; sequence: number },readerDb: DB) => {
      expect(is(readerDb,PgTransaction)).toBe(false);
      expect(identity.executionId).toBe(envelope.scope.executionId);
      sourceStarted();
      await resume;
      return texts.get(identity.sequence)!;
    });
    installProgressiveReportArchiveReader({ read });
    const operation = serialReviewRoot(connection);
    const first = processDiagnosticRetryReviews(operation,1);
    try {
      await Promise.race([started,first.then(() => { throw new Error("Review never reached its real cold source"); })]);
      expect(await automaticReviews(connection,envelope)).toMatchObject([{ state: "pending",lease_token: expect.any(String) }]);
      await assertReviewExcludesClaims(connection,envelope);
      const readCount = read.mock.calls.length;
      expect(await processDiagnosticRetryReviews(operation,1)).toEqual({ inspected: 0,inserted: 0,deferred: 0,stale: 0 });
      expect(read).toHaveBeenCalledTimes(readCount);
      expect(await plans(connection,envelope)).toEqual([]);
      resumeSource();
      expect(await first).toEqual({ inspected: 1,inserted: 1,deferred: 0,stale: 0 });
      const created = await plans(connection,envelope);
      expect(created).toHaveLength(1);
      expect(await protectedState(connection,envelope)).toEqual(before);
      expect(await processDiagnosticRetryReviews(serialReviewRoot(connection),1)).toEqual({ inspected: 0,inserted: 0,deferred: 0,stale: 0 });
      expect(await plans(connection,envelope)).toEqual(created);
      expect(await claim(connection,envelope,true)).toHaveLength(1);
      await assertNoDiagnosticPublication(connection,envelope);
    } finally {
      resumeSource();
      try { await first; } finally { installProgressiveReportArchiveReader(null); }
    }
  });
}

export async function verifyAutomaticDiagnosticNonEnrollment(
  db: DB,envelope: Envelope,failure: "hard_solver" | "material_domain" | "infrastructure",
) {
  await rollback(db,"Restore out-of-scope automatic diagnostic requeue",async connection => {
    const parent = await diagnosticParent(connection,envelope,failure);
    expect(parent.settled).toBe(true);
    const [unit] = await connection.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${envelope.scope.units[0].unitId}::uuid`);
    if (unit.state === "gap") await pending(connection,envelope,true);
    expect(await automaticReviews(connection,envelope)).toEqual([]);
    const before = await protectedState(connection,envelope);
    expect(await processDiagnosticRetryReviews(outerOperation(connection),2)).toEqual({ inspected: 0,inserted: 0,deferred: 0,stale: 0 });
    expect(await protectedState(connection,envelope)).toEqual(before);
    expect(await plans(connection,envelope)).toEqual([]);
    if (failure === "infrastructure") {
      const retry = await claim(connection,envelope);
      expect(retry).toHaveLength(envelope.scope.units.length);
      for (const lease of retry) {
        expect(lease.recoveryPlanId).toBeNull();
        const [original] = await connection.execute(sql`SELECT recipe FROM progressive_cfd_units WHERE id=${lease.id}::uuid`);
        expect(lease.recipe).toEqual(original.recipe);
      }
    }
    await assertNoDiagnosticPublication(connection,envelope);
  });
}

export async function verifyAutomaticNeverStartedProof(db: DB,envelope: Envelope) {
  await rollback(db,"Restore automatic review of a trailing cancellation",async connection => {
    const parent = await diagnosticParent(connection,envelope,"hard_solver");
    await genuineAutomaticRequeue(connection,parent,"never-started-settlement");
    const [latest] = await connection.execute(sql`SELECT sim_job_id,token FROM progressive_cfd_attempts
      WHERE unit_id=${envelope.scope.units[0].unitId}::uuid ORDER BY started_at DESC,token DESC LIMIT 1`);
    expect(latest.sim_job_id).not.toBe(envelope.scope.executionId);
    for (const change of ["unproven cancellation","missing cancellation report","cancellation precedes the physical parent"] as const)
      await rollback(connection,`Restore automatic cancellation guard: ${change}`,async scoped => {
        if (change === "unproven cancellation") await scoped.execute(sql`DELETE FROM progressive_cfd_execution_stops
          WHERE sim_job_id=${latest.sim_job_id}::uuid`);
        else if (change === "missing cancellation report") {
          await shadow(scoped,"progressive_remote_reports");
          await scoped.execute(sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${latest.sim_job_id}::uuid`);
        } else {
          await shadow(scoped,"progressive_cfd_attempts");
          await scoped.execute(sql`UPDATE progressive_cfd_attempts SET started_at=(SELECT started_at-interval '1 second'
            FROM progressive_cfd_attempts WHERE token=${envelope.scope.units[0].token}::uuid) WHERE token=${latest.token}::uuid`);
        }
        const before = await protectedState(scoped,envelope);
        expect(await processDiagnosticRetryReviews(outerOperation(scoped),1)).toEqual({ inspected: 1,inserted: 0,deferred: 0,stale: 1 });
        expect(await plans(scoped,envelope)).toEqual([]);
        expect(await protectedState(scoped,envelope)).toEqual(before);
        expect(await automaticReviews(scoped,envelope)).toMatchObject([{ state: "refused",reason: expect.any(String) }]);
        await assertReviewExcludesClaims(scoped,envelope);
        await assertNoDiagnosticPublication(scoped,envelope);
      });
  });
}


// The pilots share only fixture plumbing and the ordinary ingestion journey.
export const pilotFixture = { rollback,compose,bindNext,deliver,exerciseFastPilotReport,verifyDedicatedFastWindow,
  pilotWorkerObservation,verifyPilotWithdrawal,verifyPilotResume,verifyOrdinaryCompactResume,diagnosticParent,outerOperation,
  pending,shadow,cancelNeverStarted };
