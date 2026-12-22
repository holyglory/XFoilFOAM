import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createHash, randomUUID } from "node:crypto";
import { archivedMomentumDictionary } from "../../../packages/db/test/progressive-archive-data";
import { parseEvidenceManifest } from "../../../packages/db/src/evidence-archive-manifest";
import { registerVerifiedBrokeredEvidenceArchive } from "../../../packages/db/src/brokered-evidence-archive";
import { solverEvidenceArtifacts } from "../../../packages/db/src/schema";
import { steadySchemeStatusSql } from "../../../packages/db/src/steady-scheme";
import { resolveEngineRuntimeBuild } from "../src/engine-provenance";
import { readFileSync } from "node:fs";
import { parseCoordinates } from "@aerodb/core";
import { airfoils, analysisContentHash, categories, createClient, mediums, progressiveReportedPointSources, sealProgressiveRemoteExecution, validateProgressiveRemoteReport, type ProgressiveRemoteReport } from "@aerodb/db";
import { OPENCFD_2606_ENGINE } from "@aerodb/engine-client";
import { createMinimalSolverFixture } from "../../../packages/db/test/solver-fixture";
import { seedRuntimeProfiles } from "../../../packages/db/seed/runtime-profiles";
import { sql } from "drizzle-orm";
import { classifyRetainedProgressiveEvidence } from "../src/progressive-service";
import { storeProgressiveRemoteReport } from "@aerodb/db/progressive-remote-reports";
import type { DB } from "@aerodb/db";
import type { SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import {
  progressiveReportJobsSql,
  progressiveReportPressureSql,
  progressiveSettlementJobsSql,
} from "../src/progressive-progress-selection";
import {
  PROGRESSIVE_REPORT_BACKPRESSURE_LIMIT,
  PROGRESSIVE_TERMINAL_REPORT_JOB_PRESSURE_LIMIT,
  PROGRESSIVE_TERMINAL_REPORT_AGE_PRESSURE_MS,
  progressiveReportBackpressureIsActive,
  reconcileProgressiveRemoteProgress,
  claimLiveReportAssistJobs,releaseLiveReportAssistJobs,installLiveReportAssist,scheduleLiveReportLane,
} from "../src/progressive-remote-progress";
import { createSweeperPhaseDiagnostics } from "../src/progressive-phase-diagnostics";
import { createLiveReportAssistProcess } from "../src/live-report-assist-process";
import { liveReportAssistFixture } from "../test-support/live-report-assist-fixture";

const phaseDiagnostics = vi.hoisted(() => ({ phase: vi.fn(),
  observe:undefined as typeof import("../src/progressive-phase-diagnostics").observeSweeperPhase | undefined }));
const settlementHooks = vi.hoisted(() => ({ settle: vi.fn() }));
vi.mock("../src/progressive-phase-diagnostics", async (original) => {
  const actual = await original<typeof import("../src/progressive-phase-diagnostics")>();
  return {
    ...actual,
    observeSweeperPhase: <T>(phase: Parameters<typeof actual.observeSweeperPhase>[0], work: () => Promise<T>) => {
      phaseDiagnostics.phase(phase);
      return (phaseDiagnostics.observe??actual.observeSweeperPhase)(phase, work);
    },
  };
});
vi.mock("../src/progressive-remote-settlement", async (original) => ({
  ...(await original<typeof import("../src/progressive-remote-settlement")>()),
  settleProgressiveRemoteJob: settlementHooks.settle,
}));
afterEach(() => {phaseDiagnostics.phase.mockClear();phaseDiagnostics.observe=undefined;});
afterEach(() => settlementHooks.settle.mockReset());
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllEnvs();
});
beforeEach(() => {
  settlementHooks.settle.mockResolvedValue({
    kind: "waiting",
    reason: "test fixture",
  });
});

it("preserves report-only backpressure and raises drain pressure for overdue or numerous terminal jobs", () => {
  expect(
    progressiveReportBackpressureIsActive(
      PROGRESSIVE_REPORT_BACKPRESSURE_LIMIT - 1,
    ),
  ).toBe(false);
  expect(
    progressiveReportBackpressureIsActive(
      PROGRESSIVE_REPORT_BACKPRESSURE_LIMIT,
    ),
  ).toBe(true);
  expect(progressiveReportBackpressureIsActive(2500)).toBe(true);
  expect(progressiveReportBackpressureIsActive(Number.NaN)).toBe(false);
  expect(progressiveReportBackpressureIsActive(1, 1, PROGRESSIVE_TERMINAL_REPORT_AGE_PRESSURE_MS - 1)).toBe(false);
  expect(progressiveReportBackpressureIsActive(1, 1, PROGRESSIVE_TERMINAL_REPORT_AGE_PRESSURE_MS)).toBe(true);
  expect(progressiveReportBackpressureIsActive(8, PROGRESSIVE_TERMINAL_REPORT_JOB_PRESSURE_LIMIT, 0)).toBe(true);
  expect(progressiveReportBackpressureIsActive(7, PROGRESSIVE_TERMINAL_REPORT_JOB_PRESSURE_LIMIT - 1, 0)).toBe(false);
  expect(progressiveReportBackpressureIsActive(1, 0, PROGRESSIVE_TERMINAL_REPORT_AGE_PRESSURE_MS)).toBe(false);
  expect(progressiveReportBackpressureIsActive(1, Number.NaN, 60_000)).toBe(false);
  expect(progressiveReportBackpressureIsActive(1, 1, Number.NaN)).toBe(false);
});

it.each([
  { pendingReports: 0, terminalJobs: 0, ageMs: 0, pressured: false },
  { pendingReports: 1999, terminalJobs: 0, ageMs: 0, pressured: false },
  { pendingReports: 2000, terminalJobs: 0, ageMs: 0, pressured: true },
  { pendingReports: 100, terminalJobs: 1, ageMs: 60_000, pressured: true },
  { pendingReports: 100, terminalJobs: 8, ageMs: 0, pressured: true },
])(
  "keeps both selected budgets through the campaign cap: $pendingReports reports, $terminalJobs terminal, $ageMs ms",
  async ({ pendingReports, terminalJobs, ageMs, pressured }) => {
    const campaignId = "bounded-campaign";
    const reports = Array.from({ length: 64 }, (_, index) => ({
      sim_job_id:
        index >= 6 && index < 48
          ? `stopped-report-${index}`
          : `active-report-${index}`,
      campaign_id: campaignId,
    }));
    const settlements = Array.from({ length: 128 }, (_, index) => ({
      sim_job_id: `settlement-${index}`,
      campaign_id: campaignId,
    }));
    const selectionExecute = vi
      .fn()
      .mockResolvedValue([])
      .mockResolvedValueOnce([{ jit: "on" }])
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce(settlements);
    const execute = vi
      .fn()
      .mockResolvedValueOnce([{ pending_reports: pendingReports, pending_terminal_jobs: terminalJobs, oldest_terminal_age_ms: ageMs }])
      .mockResolvedValueOnce(reports)
      .mockResolvedValue([]);
    let activeTransactions = 0;
    let maximumActive = 0;
    const missingDispatch = {
      execute: vi.fn(async () => {
        maximumActive = Math.max(maximumActive, ++activeTransactions);
        await Promise.resolve();
        activeTransactions -= 1;
        return [];
      }),
    } as unknown as DB;
    const transaction = vi
      .fn((run: (transaction: DB) => Promise<unknown>, _config?: unknown) =>
        run(missingDispatch),
      )
      .mockImplementationOnce((run) =>
        run({ execute: selectionExecute } as unknown as DB),
      );
    const connection = { execute, transaction } as unknown as DB;
    const receipt = await reconcileProgressiveRemoteProgress(connection);
    const dialect = new PgDialect();
    const statement = (query: SQL) => {
      const { sql, params } = dialect.sqlToQuery(query);
      return { sql, params };
    };
    const selectionQueries = selectionExecute.mock.calls.map(([query]) =>
      statement(query as SQL),
    );
    expect(selectionQueries).toEqual([
      { sql: "SHOW jit", params: [] },
      { sql: "SET LOCAL jit = off", params: [] },
      statement(progressiveSettlementJobsSql()),
      { sql: "SELECT set_config('jit', $1, true)", params: ["on"] },
    ]);
    expect(statement(execute.mock.calls[0][0] as SQL)).toEqual(statement(progressiveReportPressureSql()));
    expect(statement(execute.mock.calls[1][0] as SQL)).toEqual(
      statement(progressiveReportJobsSql(undefined, pressured ? 48 : 8)),
    );
    expect(execute.mock.invocationCallOrder[0]).toBeLessThan(
      selectionExecute.mock.invocationCallOrder[0],
    );
    expect(transaction.mock.calls[0][1]).toEqual({ accessMode: "read only" });
    // Reconciliation runs after the settlement transaction has restored JIT.
    expect(selectionExecute.mock.invocationCallOrder.at(-1)).toBeLessThan(
      execute.mock.invocationCallOrder[2],
    );
    expect(missingDispatch.execute).toHaveBeenCalled();
    const processed = receipt.errors.map((error) => error.executionId);
    expect(processed).toHaveLength(pressured ? 80 : 16);
    expect(processed.filter((id) => id.startsWith("settlement-"))).toHaveLength(
      pressured ? 32 : 8,
    );
    expect(processed).toEqual(
      expect.arrayContaining(["stopped-report-6", "stopped-report-7"]),
    );
    expect(processed.filter((id) => id.includes("report-"))).toHaveLength(pressured ? 48 : 8);
    expect(processed.filter((id) => id.startsWith("active-report-"))).toHaveLength(6);
    expect(processed).not.toContain(pressured ? "active-report-48" : "stopped-report-8");
    if (pressured) expect(processed).toContain("stopped-report-47");
    expect(
      receipt.errors.every(
        (error) =>
          error.reason === "Remote progress has no exact dispatch owner",
      ),
    ).toBe(true);
    expect(receipt.settled).toBe(0);
    expect(maximumActive).toBe(1);
    expect(phaseDiagnostics.phase.mock.calls).toEqual(
      processed.map(() => ["report_apply_batch"]),
    );
  },
);

it.each(["pressure", "report", "settlement"])(
  "propagates %s selection failure before any reconciliation",
  async (phase) => {
    const failure = new Error("selection unavailable");
    let index = 0;
    const selectionExecute = vi.fn(async () => {
      const current = index++;
      if (current === 2) throw failure;
      return current === 0 ? [{ jit: "on" }] : [];
    });
    const execute =
      phase === "pressure" ? vi.fn().mockRejectedValue(failure)
        : phase === "report" ? vi.fn().mockResolvedValueOnce([{}]).mockRejectedValue(failure)
          : vi.fn().mockResolvedValueOnce([{}]).mockResolvedValue([]);
    const transaction = vi.fn(
      async (run: (transaction: DB) => Promise<unknown>) =>
        run({ execute: selectionExecute } as unknown as DB),
    );
    await expect(
      reconcileProgressiveRemoteProgress({
        execute,
        transaction,
      } as unknown as DB),
    ).rejects.toBe(failure);
    expect(execute).toHaveBeenCalledTimes(phase === "pressure" ? 1 : 2);
    expect(phaseDiagnostics.phase).not.toHaveBeenCalled();
    if (phase !== "settlement") expect(transaction).not.toHaveBeenCalled();
    else expect(transaction).toHaveBeenCalledOnce();
  },
);

it("returns an empty scope without opening a selection transaction", async () => {
  const execute = vi.fn();
  const transaction = vi.fn();
  expect(
    await reconcileProgressiveRemoteProgress(
      { execute, transaction } as unknown as DB,
      { jobIds: [] },
    ),
  ).toEqual({
    applied: 0,
    indexed: 0,
    stopped: 0,
    settled: 0,
    waiting: 0,
    errors: [],
  });
  expect(transaction).not.toHaveBeenCalled();
  expect(execute).not.toHaveBeenCalled();
  expect(phaseDiagnostics.phase).not.toHaveBeenCalled();
});

const classificationClient = createClient({ max: 1 });
afterAll(() => classificationClient.sql.end());

it("keeps the existing live assist applying mid-settlement uploads through real SQL while the hub event loop is CPU blocked",async()=>{
  vi.useRealTimers();vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE","hub");
  phaseDiagnostics.observe=createSweeperPhaseDiagnostics();
  const fixture=await liveReportAssistFixture();
  vi.stubEnv("DATABASE_URL",fixture.url);vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET","");
  const {db}=fixture.parent,root=new AbortController();
  let releaseSettlement!:()=>void,beginCpu!:()=>void,cpuFinished!:()=>void,began!:()=>void,releaseOther!:()=>void;
  const holding=new Promise<void>(resolve=>{releaseSettlement=resolve;});
  const spin=new Promise<void>(resolve=>{beginCpu=resolve;});
  const spun=new Promise<void>(resolve=>{cpuFinished=resolve;});
  const started=new Promise<void>(resolve=>{began=resolve;});
  const otherHold=new Promise<void>(resolve=>{releaseOther=resolve;});
  let reconcile:Promise<unknown>|undefined,other:Promise<unknown>|undefined,remove:()=>void=()=>{};
  const assist=createLiveReportAssistProcess({signal:root.signal,claim:()=>claimLiveReportAssistJobs(db),
    release:releaseLiveReportAssistJobs,fallback:(id,signal)=>scheduleLiveReportLane(db,id,signal)});
  let blockStart=0,blockEnd=0;
  try{
    const terminalCampaign=await fixture.campaign(),liveCampaign=await fixture.campaign();
    const terminal=await fixture.make(terminalCampaign,"ingesting");
    const live:Array<Awaited<ReturnType<typeof fixture.make>>>=[];
    for(let i=0;i<7;i++)live.push(await fixture.make(liveCampaign));
    const blocked=await fixture.make(terminalCampaign);
    const disabled=await fixture.make(liveCampaign,"done");
    const stopped=await fixture.make(liveCampaign);
    const observed=new Date().toISOString();
    const stopProof={version:1,job_id:stopped.id,execution_stopped:true,producer_stopped:true,
      namespace_verified:true,remaining:[],observed_at:observed,error:null,fence:"terminal_result",ownership_basis:"recorded_execution_namespace"};
    await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${stopped.id}::uuid,${stopped.id},${stopped.epochId}::uuid,${JSON.stringify(stopProof)}::jsonb,${analysisContentHash(stopProof)},${observed}::timestamptz)`);
    const listener=await fixture.parent.sql.listen("live_assist_pool_probe",()=>{});
    remove=installLiveReportAssist(db,assist);
    settlementHooks.settle.mockImplementation(async(_db,id)=>{
      if(String(id)!==terminal.id)return {kind:"waiting",reason:"out of scope"};
      return db.transaction(async tx=>{
        await tx.execute(sql`SELECT id FROM sim_campaigns WHERE id=${terminalCampaign}::uuid FOR UPDATE`);
        began();await spin;
        if(root.signal.aborted)return {kind:"waiting",reason:"fixture shutdown"};
        blockStart=Date.now();const until=performance.now()+18_000;
        // Actual synchronous JSON CPU work, not an asynchronous timer/stub.
        while(performance.now()<until)JSON.parse('{"history":[0,1,2,3,4,5,6,7]}');
        blockEnd=Date.now();cpuFinished();await holding;
        return {kind:"waiting",reason:"fixture terminal held"};
      });
    });
    reconcile=reconcileProgressiveRemoteProgress(db,{automatic:true,signal:root.signal});
    await started;
    let otherStarted!:()=>void;const otherReady=new Promise<void>(resolve=>{otherStarted=resolve;});
    other=db.transaction(async tx=>{await tx.execute(sql`SELECT id FROM sync_api_settings WHERE id=1 FOR SHARE`);otherStarted();await otherHold;});
    await otherReady;
    // Both parent transactions plus the separate LISTEN are in use. The third
    // parent query connection must still complete the exact apply path.
    const independent=await fixture.make(liveCampaign);
    await storeProgressiveRemoteReport(db,{executionId:independent.id,solverId:independent.solverId,promiseId:independent.promiseId,report:independent.report});
    expect(await reconcileProgressiveRemoteProgress(db,{jobIds:[independent.id]})).toMatchObject({applied:1,errors:[]});
    for(const job of [...live,disabled,stopped])await storeProgressiveRemoteReport(db,{executionId:job.id,solverId:job.solverId,promiseId:job.promiseId,report:job.report});
    // Admission after handoff is intentionally outside this assist's roster.
    const later=await fixture.make(liveCampaign);
    await storeProgressiveRemoteReport(db,{executionId:later.id,solverId:later.solverId,promiseId:later.promiseId,report:later.report});
    beginCpu();await spun;
    const during=await fixture.observer.db.execute(sql`SELECT sim_job_id,applied_at FROM progressive_remote_progress_receipts
      WHERE sim_job_id IN (${sql.join(live.map(job=>sql`${job.id}::uuid`),sql`,`)})`);
    expect(during.length).toBeGreaterThan(0);
    expect(during.some(row=>new Date(String(row.applied_at)).getTime()>=blockStart && new Date(String(row.applied_at)).getTime()<blockEnd)).toBe(true);
    await vi.waitFor(async()=>expect((await fixture.observer.db.execute(sql`SELECT count(*)::int AS n FROM progressive_remote_progress_receipts
      WHERE sim_job_id IN (${sql.join(live.map(job=>sql`${job.id}::uuid`),sql`,`)})`))[0]).toEqual({n:7}),{timeout:30_000,interval:100});
    expect(await fixture.observer.db.execute(sql`SELECT sim_job_id FROM progressive_remote_progress_receipts
      WHERE sim_job_id IN (${disabled.id}::uuid,${stopped.id}::uuid,${later.id}::uuid)`)).toEqual([]);
    expect(settlementHooks.settle.mock.calls.map(call=>String(call[1]))).not.toContain(live[0]!.id);
    // Same-campaign locks remain authoritative. Abort/drain an actual assist
    // query waiting for that lock before allowing the parent to commit it.
    await storeProgressiveRemoteReport(db,{executionId:blocked.id,solverId:blocked.solverId,promiseId:blocked.promiseId,report:blocked.report});
    await vi.waitFor(async()=>expect(Number((await fixture.observer.db.execute(sql`SELECT count(*)::int AS n FROM pg_stat_activity
      WHERE datname=current_database() AND wait_event_type='Lock' AND position('FOR UPDATE OF campaign' in query)>0`))[0]!.n))
      .toBeGreaterThan(0),{timeout:15_000,interval:100});
    const drainStart=performance.now();root.abort();await assist.close();
    expect(performance.now()-drainStart).toBeLessThan(7000);
    expect(await fixture.observer.db.execute(sql`SELECT sim_job_id FROM progressive_remote_progress_receipts WHERE sim_job_id=${blocked.id}::uuid`)).toEqual([]);
    releaseSettlement();releaseOther();await reconcile;await other;
    // Last release has drained the child; the existing exact manual path can
    // consume the newly admitted execution without sharing or duplicating it.
    expect(await reconcileProgressiveRemoteProgress(db,{jobIds:[later.id]})).toMatchObject({applied:1,errors:[]});
    await listener.unlisten();
    console.info("isolated live assist proof",JSON.stringify({parentQueryLimit:3,assistQueryLimit:1,listenerLimit:1,
      parentBlockedMs:blockEnd-blockStart,receiptsDuringBlock:during.length,liveJobs:7}));
  }finally{
    root.abort();beginCpu?.();releaseSettlement?.();releaseOther?.();
    await reconcile?.catch(()=>{});await other?.catch(()=>{});remove();await assist.close();await fixture.close();
  }
},180_000);

it("applies a bounded live report prefix through real storage", async () => {
  const rollback = new Error("rollback live report ingestion fixture");
  await classificationClient.db.transaction(async transaction => {
    const db = transaction as unknown as DB;
    const namespace = randomUUID();
    const prefix = `live-progress-${namespace}`;
    const mediumSlug = `${prefix}-air`;
    await seedRuntimeProfiles(db);
    await db.insert(mediums).values({
      slug: mediumSlug, name: `${prefix} air`, phase: "gas", density: 1.225,
      viscosityModel: "constant", constantDynamicViscosity: 1.8375e-5,
      dynamicViscosity: 1.8375e-5, kinematicViscosity: 1.5e-5, speedOfSound: 340.3,
    });
    const [category] = await db.insert(categories).values({
      slug: prefix, name: prefix, path: prefix, depth: 0,
    }).returning();
    const geometry = parseCoordinates(readFileSync(
      new URL("../../../packages/db/seed/selig-database/ag24.dat", import.meta.url), "utf8",
    ));
    const [airfoil] = await db.insert(airfoils).values({
      slug: prefix, name: `${prefix} AG24`, categoryId: category.id,
      points: geometry.points, pointFormat: geometry.format, source: "selig-database",
    }).returning();
    const setup = await createMinimalSolverFixture(db, prefix, mediumSlug);
    const [epoch] = await db.execute(sql`SELECT id FROM calculation_epochs WHERE current LIMIT 1`);
    if (!epoch) throw new Error("Live progress fixture requires the current calculation epoch");
    const executionId = randomUUID();
    const solverId = randomUUID();
    const promiseId = randomUUID();
    const units = [0, 5].map(alpha => ({ unitId: randomUUID(), token: randomUUID(), alpha, activeBudgetSeconds: 900 }));
    const scope = {
      executionContract: "progressive-cfd-v1" as const,
      executionId, epochId: String(epoch.id), generationId: randomUUID(),
      targetId: analysisContentHash({ namespace, target: "live-progress" }),
      stage: 3, recipeId: analysisContentHash({ revision: setup.revisionId }),
      tokens: units.map(unit => unit.token), units,
    };
    const request = {
      execution_id: executionId, airfoil: { name: String(airfoil.slug) },
      chord_lengths: [0.987654], speeds: [19.876543], aoa: { angles: units.map(unit => unit.alpha) },
      expected_engine: OPENCFD_2606_ENGINE, expected_execution_pool: "live-progress-boundary",
      expected_solver_budget_version: 2, expected_mesh_recovery_version: 3,
      solver: { warm_start: true }, resources: { case_concurrency: 1, case_solver_budget_seconds: 900 },
    };
    const envelope = sealProgressiveRemoteExecution({ solverId, promiseId, scope, request });
    const runtime = {
      ...OPENCFD_2606_ENGINE, build_id: "live-progress-boundary",
      application_source_sha256: analysisContentHash({ namespace }),
    };
    const campaignId = randomUUID();
    await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
      VALUES(${campaignId}::uuid,${namespace},'Live progress boundary fixture',${namespace},'active')`);
    await db.execute(sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,reference_chord_m,simulation_preset_revision_id,campaign_id,
      engine_job_id,status,engine_state,total_cases,completed_cases,request_payload)
      VALUES(${executionId}::uuid,${airfoil.id}::uuid,${JSON.stringify([setup.bcId])}::jsonb,0.987654,${setup.revisionId}::uuid,
        ${campaignId}::uuid,${executionId},'running','running',2,0,
        ${JSON.stringify({ engineRequest: request, progressive: scope })}::jsonb)`);
    await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name)
      VALUES(${solverId}::uuid,${executionId},'Live progress boundary fixture')`);
    await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,status,"expiresAt")
      VALUES(${promiseId}::uuid,${solverId}::uuid,${airfoil.id}::uuid,${setup.revisionId}::uuid,2,'active',clock_timestamp()+interval '1 hour')`);
    await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES(${executionId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    const report = (sequence: number, completedCases: number): ProgressiveRemoteReport =>
      validateProgressiveRemoteReport({
        version: 1, solverId, promiseId, executionId, assignmentSignature: envelope.contentSignature, sequence,
        status: {
          job_id: executionId, state: "running", total_cases: 2, completed_cases: completedCases,
          engine: runtime, solver_budget_progress: {
            version: 1, job_id: executionId, observed_at: `2026-12-18T19:00:0${sequence}Z`,
            cases: units.slice(0, completedCases).map(unit => ({
              chord: 0.987654, speed: 19.876543, aoa_deg: unit.alpha,
              solver_active_seconds: 10 * sequence, limit_seconds: 900, solver_running: false,
            })),
          },
        },
        result: {
          job_id: executionId, state: "running", engine: runtime,
          execution_pool: "live-progress-boundary", polars: [],
        },
        stopProof: null,
      }, envelope).report;
    await storeProgressiveRemoteReport(db, { executionId, solverId, promiseId, report: report(1, 0) });
    await storeProgressiveRemoteReport(db, { executionId, solverId, promiseId, report: report(2, 1) });

    const receipt = await reconcileProgressiveRemoteProgress(db, { jobIds: [executionId] });
    expect(receipt).toMatchObject({ applied: 2, indexed: 0, stopped: 0, settled: 0, waiting: 1, errors: [] });
    expect(await db.execute(sql`SELECT sequence::integer AS sequence FROM progressive_remote_progress_receipts
      WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`)).toEqual([{ sequence: 1 }, { sequence: 2 }]);
    expect(await db.execute(sql`SELECT sequence::integer AS sequence FROM progressive_remote_report_inventories
      WHERE sim_job_id=${executionId}::uuid ORDER BY sequence`)).toEqual([{ sequence: 1 }, { sequence: 2 }]);
    expect(await db.execute(sql`SELECT completed_cases::integer AS completed_cases,engine_state,status FROM sim_jobs WHERE id=${executionId}::uuid`))
      .toEqual([{ completed_cases: 1, engine_state: "running", status: "running" }]);
    expect(await db.execute(sql`SELECT count(*)::integer AS count FROM progressive_remote_report_obligations
      WHERE sim_job_id=${executionId}::uuid`)).toEqual([{ count: 0 }]);
    throw rollback;
  }).catch(error => { if (error !== rollback) throw error; });
});

it("applies a fresh same-campaign report while terminal settlement is still held", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
  const rollback = new Error("rollback live report lane fixture");
  let releaseSettlement!: (value: { kind: "settled"; counts: {
    complete: number; retry: number; gaps: number; cancelled: number; waiting: number;
  } }) => void;
  let settlementStarted!: () => void;
  const settlementPending = new Promise<{ kind: "settled"; counts: {
    complete: number; retry: number; gaps: number; cancelled: number; waiting: number;
  } }>(resolve => { releaseSettlement = resolve; });
  const settlementBegun = new Promise<void>(resolve => { settlementStarted = resolve; });
  const owner = new AbortController();
  const rounds = Array.from({ length: 2 }, () => {
    let finish!: () => void;
    const complete = new Promise<void>(resolve => { finish = resolve; });
    return { complete, finish };
  });
  let settlingExecutionId: string;
  const originalLog = console.log;
  const log = vi.spyOn(console, "log").mockImplementation((...values) => {
    originalLog(...values);
    try {
      const event = typeof values[0] === "string" ? JSON.parse(values[0]) : null;
      if (event?.component === "progressive-live-report-lane" && event.settlingExecutionId === settlingExecutionId)
        rounds[Number(event.round) - 1]?.finish();
    } catch { /* Other service log lines are not round-completion events. */ }
  });
  await classificationClient.db.transaction(async transaction => {
    const db = transaction as unknown as DB;
    const namespace = randomUUID();
    const prefix = `live-lane-${namespace}`;
    const mediumSlug = `${prefix}-air`;
    await seedRuntimeProfiles(db);
    await db.insert(mediums).values({
      slug: mediumSlug, name: `${prefix} air`, phase: "gas", density: 1.225,
      viscosityModel: "constant", constantDynamicViscosity: 1.8375e-5,
      dynamicViscosity: 1.8375e-5, kinematicViscosity: 1.5e-5, speedOfSound: 340.3,
    });
    const [category] = await db.insert(categories).values({
      slug: prefix, name: prefix, path: prefix, depth: 0,
    }).returning();
    const geometry = parseCoordinates(readFileSync(
      new URL("../../../packages/db/seed/selig-database/ag24.dat", import.meta.url), "utf8",
    ));
    const [airfoil] = await db.insert(airfoils).values({
      slug: prefix, name: `${prefix} AG24`, categoryId: category.id,
      points: geometry.points, pointFormat: geometry.format, source: "selig-database",
    }).returning();
    const setup = await createMinimalSolverFixture(db, prefix, mediumSlug);
    const [epoch] = await db.execute(sql`SELECT id FROM calculation_epochs WHERE current LIMIT 1`);
    if (!epoch) throw new Error("Live report lane requires the current calculation epoch");
    const campaignId = randomUUID();
    await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
      VALUES(${campaignId}::uuid,${namespace},'Live report lane fixture',${namespace},'active')`);

    const makeExecution = async (status: "ingesting" | "running", engineState: "completed" | "running") => {
      const executionId = randomUUID();
      const solverId = randomUUID();
      const promiseId = randomUUID();
      const unit = { unitId: randomUUID(), token: randomUUID(), alpha: 0, activeBudgetSeconds: 900 };
      const scope = {
        executionContract: "progressive-cfd-v1" as const,
        executionId, epochId: String(epoch.id), generationId: randomUUID(),
        targetId: analysisContentHash({ namespace, executionId }),
        stage: 3, recipeId: analysisContentHash({ revision: setup.revisionId }),
        tokens: [unit.token], units: [unit],
      };
      const pool = `${prefix}-pool`;
      const request = {
        execution_id: executionId, airfoil: { name: String(airfoil.slug) },
        chord_lengths: [0.987654], speeds: [19.876543], aoa: { angles: [unit.alpha] },
        expected_engine: OPENCFD_2606_ENGINE, expected_execution_pool: pool,
        expected_solver_budget_version: 2, expected_mesh_recovery_version: 3,
        solver: { warm_start: true }, resources: { case_concurrency: 1, case_solver_budget_seconds: 900 },
      };
      const envelope = sealProgressiveRemoteExecution({ solverId, promiseId, scope, request });
      const runtime = {
        ...OPENCFD_2606_ENGINE, build_id: pool,
        application_source_sha256: analysisContentHash({ namespace }),
      };
      await db.execute(sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,reference_chord_m,simulation_preset_revision_id,campaign_id,
        engine_job_id,status,engine_state,total_cases,completed_cases,request_payload)
        VALUES(${executionId}::uuid,${airfoil.id}::uuid,${JSON.stringify([setup.bcId])}::jsonb,0.987654,${setup.revisionId}::uuid,
          ${campaignId}::uuid,${executionId},${status},${engineState},1,0,
          ${JSON.stringify({ engineRequest: request, progressive: scope })}::jsonb)`);
      await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name)
        VALUES(${solverId}::uuid,${executionId},'Live report lane fixture')`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,status,"expiresAt")
        VALUES(${promiseId}::uuid,${solverId}::uuid,${airfoil.id}::uuid,${setup.revisionId}::uuid,1,'active',clock_timestamp()+interval '1 hour')`);
      await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
        VALUES(${executionId}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
      const report = validateProgressiveRemoteReport({
        version: 1, solverId, promiseId, executionId, assignmentSignature: envelope.contentSignature, sequence: 1,
        status: {
          job_id: executionId, state: "running", total_cases: 1, completed_cases: 0, engine: runtime,
          solver_budget_progress: {
            version: 1, job_id: executionId, observed_at: "2026-12-18T19:00:00Z", cases: [],
          },
        },
        result: { job_id: executionId, state: "running", engine: runtime, execution_pool: pool, polars: [] },
        stopProof: null,
      }, envelope).report;
      return { executionId, solverId, promiseId, report };
    };

    const terminal = await makeExecution("ingesting", "completed");
    settlingExecutionId = terminal.executionId;
    settlementHooks.settle.mockImplementation(async (_db, executionId) => {
      if (String(executionId) !== terminal.executionId)
        return { kind: "waiting", reason: "unscoped test callback" };
      settlementStarted();
      return settlementPending;
    });
    const runningJobs: Array<Awaited<ReturnType<typeof makeExecution>>> = [];
    for (let index = 0; index < 7; index += 1)
      runningJobs.push(await makeExecution("running", "running"));
    const reconciliation = reconcileProgressiveRemoteProgress(db, {
      automatic: true,
      signal: owner.signal,
    });
    await settlementBegun;
    const settlementCallsBeforeLane = settlementHooks.settle.mock.calls.length;
    expect(settlementCallsBeforeLane).toBeGreaterThan(0);
    expect(settlementHooks.settle.mock.calls.map(call => String(call[1])))
      .toEqual([terminal.executionId]);
    expect(vi.getTimerCount()).toBe(1);
    for (const running of runningJobs)
      await storeProgressiveRemoteReport(db, {
        executionId: running.executionId,
        solverId: running.solverId,
        promiseId: running.promiseId,
        report: running.report,
      });

    await vi.advanceTimersByTimeAsync(15_000);
    // The final receipt can be visible while the round still awaits polledAt.
    // Wait for the real completion event, not an arbitrary number of JS turns.
    await rounds[0].complete;
    const countApplied = async () => Number((await db.execute(sql`SELECT count(*)::integer AS count
      FROM progressive_remote_progress_receipts
      WHERE sim_job_id IN (${sql.join(runningJobs.map(job => sql`${job.executionId}::uuid`), sql`, `)})`))[0]?.count ?? 0);
    expect(await countApplied()).toBe(6);
    const receipts = await db.execute(sql`SELECT sim_job_id::text AS sim_job_id, sequence::integer AS sequence
      FROM progressive_remote_progress_receipts
      WHERE sim_job_id IN (${sql.join(runningJobs.map(job => sql`${job.executionId}::uuid`), sql`, `)})
      ORDER BY sim_job_id`);
    expect(receipts).toHaveLength(6);
    expect(new Set(receipts.map(receipt => String(receipt.sim_job_id))).size).toBe(6);
    expect(receipts.every(receipt => Number(receipt.sequence) === 1)).toBe(true);
    expect(settlementHooks.settle).toHaveBeenCalledTimes(settlementCallsBeforeLane);
    expect(vi.getTimerCount()).toBe(1);

    await vi.advanceTimersByTimeAsync(2_000);
    await rounds[1].complete;
    expect(await countApplied()).toBe(7);

    releaseSettlement({ kind: "settled", counts: { complete: 0, retry: 0, gaps: 0, cancelled: 0, waiting: 0 } });
    const receipt = await reconciliation;
    expect(receipt.settled).toBe(1);
    expect(receipt.errors).toEqual([]);
    expect(vi.getTimerCount()).toBe(0);
    throw rollback;
  }).catch(error => { if (error !== rollback) throw error; }).finally(() => {
    owner.abort();
    releaseSettlement({ kind: "settled", counts: { complete: 0, retry: 0, gaps: 0, cancelled: 0, waiting: 0 } });
    log.mockRestore();
  });
});

it("classifies a healthy settled precise job through the native verifier after a broken candidate, retaining both raw attempts", async () => {
  const rollback = new Error("rollback retained classification fixture");
  await classificationClient.db.transaction(async transaction => {
    const db = transaction as unknown as DB;
    const namespace = randomUUID();
    const prefix = `classification-${namespace}`,mediumSlug = `${prefix}-air`;
    // This check requires only migrations. Seed its prerequisites in the same
    // rollback-only transaction rather than borrowing another suite's setup.
    await seedRuntimeProfiles(db);
    await db.insert(mediums).values({
      slug:mediumSlug,name:`${prefix} air`,phase:"gas",density:1.225,
      viscosityModel:"constant",constantDynamicViscosity:1.8375e-5,
      dynamicViscosity:1.8375e-5,kinematicViscosity:1.5e-5,speedOfSound:340.3,
    });
    const [category] = await db.insert(categories).values({
      slug:prefix,name:prefix,path:prefix,depth:0,
    }).returning();
    const geometry = parseCoordinates(readFileSync(
      new URL("../../../packages/db/seed/selig-database/ag24.dat",import.meta.url),"utf8",
    ));
    const [airfoil] = await db.insert(airfoils).values({
      slug:prefix,name:`${prefix} AG24`,categoryId:category.id,
      points:geometry.points,pointFormat:geometry.format,source:"selig-database",
    }).returning();
    const setup = await createMinimalSolverFixture(db, prefix, mediumSlug);
    const [context] = await db.execute(sql`SELECT epoch.id AS epoch_id,airfoil.id AS airfoil_id,airfoil.slug
      FROM calculation_epochs epoch CROSS JOIN airfoils airfoil WHERE epoch.current AND airfoil.id=${airfoil.id}::uuid LIMIT 1`);
    if (!context) throw new Error("Retained classification requires seeded geometry and the current epoch");
    const campaignId = randomUUID(), planId = randomUUID(), generationId = randomUUID(), workId = randomUUID();
    const targetId = analysisContentHash({ namespace }), recipeId = analysisContentHash({ revision: setup.revisionId });
    await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
      VALUES(${campaignId}::uuid,${namespace},'Retained classification regression',${namespace},'active')`);
    await db.execute(sql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
      VALUES(${planId}::uuid,${campaignId}::uuid,1,'initial','{}','{}')`);
    await db.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${planId}::uuid WHERE id=${campaignId}::uuid`);
    await db.execute(sql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical) VALUES(${targetId},${context.airfoil_id}::uuid,'{}')`);
    await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage)
      VALUES(${generationId}::uuid,${context.epoch_id}::uuid,${campaignId}::uuid,${planId}::uuid,${namespace},${targetId},3)`);
    await db.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
      VALUES(${generationId}::uuid,${targetId},${setup.revisionId}::uuid,ARRAY[0,5]::float8[],'{}')`);
    await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
      VALUES(${workId}::uuid,${generationId}::uuid,${targetId},3,'gap')`);
    await db.execute(sql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,execution_revision_id,recipe)
      VALUES(${recipeId},${setup.revisionId}::uuid,${setup.revisionId}::uuid,'{}')`);
    const chord = 0.987654;
    const jobs: Array<{ id: string; rawId: string; resultId: string }> = [];
    for (const [ordinal, alpha] of [0,5].entries()) {
      const id = randomUUID(), rawId = randomUUID(), resultId = randomUUID(), solverId = randomUUID(), promiseId = randomUUID();
      const unitId = randomUUID(), token = randomUUID();
      jobs.push({ id, rawId, resultId });
      const envelope = sealProgressiveRemoteExecution({ solverId, promiseId,
        scope: { executionContract: "progressive-cfd-v1", executionId: id, epochId: String(context.epoch_id), generationId,
          targetId, stage: 3, recipeId, tokens: [token], units: [{ unitId, token, alpha, activeBudgetSeconds: 900 }] },
        request: { execution_id: id, airfoil: { name: String(context.slug) }, chord_lengths: [chord], speeds: [19.876543],
          aoa: { angles: [alpha] }, expected_engine: OPENCFD_2606_ENGINE, expected_execution_pool: "classification-regression",
          expected_solver_budget_version: 2, expected_mesh_recovery_version: 3,
          solver: { warm_start: true, flow_solver_family: "simpleFoam", momentum_scheme: "linearUpwind" },
          resources: { case_concurrency: 1, case_solver_budget_seconds: 900 } } });
      const runtime = { ...OPENCFD_2606_ENGINE, build_id: "classification-regression", application_source_sha256: analysisContentHash({ namespace }) };
      // The verifier must reach the missing hold certificate with a proven
      // requested order, even after an unrelated job's transaction fails.
      const provenance = await resolveEngineRuntimeBuild(db, runtime);
      if (!provenance) throw new Error("Missing retained classification runtime");
      const bytes = Buffer.from(JSON.stringify({ files: [archivedMomentumDictionary(envelope.request.solver!)] }));
      const manifestSha256 = createHash("sha256").update(bytes).digest("hex");
      const payload = { aoa_deg: alpha, case_slug: `a${alpha}`, fidelity: "rans", rans_hold_certificate: null, cl: 0.6, cd: 0.02, cm: -0.03,
        method_key: "openfoam.rans", evidence_artifacts: [{ kind: "manifest", path: `a${alpha}/evidence_manifest.json`,
          mime_type: "application/json", sha256: manifestSha256, byte_size: bytes.byteLength }],
        engine: runtime, execution_pool: "classification-regression",
        converged: true, unsteady: false, first_order_fallback: false, solver_active_seconds: 48, mesh_recovery_version: 3,
        steady_history: { iterations: [200,400,600,800,1000,1200,1400,1600,1800,2000], cl: Array(10).fill(0.6),
          cd: Array(10).fill(0.02), cm: Array(10).fill(-0.03), window: { start_iter: 1000, end_iter: 2000 }, mean_stable: true } };
      const proof = { version: 1, job_id: id, execution_stopped: true, producer_stopped: true, namespace_verified: true,
        remaining: [], observed_at: "2026-12-15T00:00:00Z", error: null, fence: "terminal_result",
        ownership_basis: "recorded_execution_namespace" };
      const report = validateProgressiveRemoteReport({ version: 1, solverId, promiseId, executionId: id,
        assignmentSignature: envelope.contentSignature, sequence: 1, status: { job_id: id, state: "completed", total_cases: 1, completed_cases: 1 },
        result: { job_id: id, state: "completed", engine: runtime, execution_pool: "classification-regression",
          polars: [{ chord, speed: 19.876543, reynolds: 1234567, points: [payload] }] }, stopProof: proof }, envelope);
      const pointSignature = progressiveReportedPointSources(report.report.result!)[0].contentSignature;
      await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name)
        VALUES(${solverId}::uuid,${id},'Retained classification fixture')`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,status,"expiresAt")
        VALUES(${promiseId}::uuid,${solverId}::uuid,${context.airfoil_id}::uuid,${setup.revisionId}::uuid,1,'cancelled',clock_timestamp())`);
      await db.execute(sql`INSERT INTO sim_jobs(id,airfoil_id,bc_ids,reference_chord_m,simulation_preset_revision_id,campaign_id,engine_job_id,status,engine_state,total_cases,completed_cases,
        request_payload,"ingestedAt") VALUES(${id}::uuid,${context.airfoil_id}::uuid,${JSON.stringify([setup.bcId])}::jsonb,${chord},${setup.revisionId}::uuid,
        ${campaignId}::uuid,${id},'done','completed',1,1,${JSON.stringify({ progressive: envelope.scope, engineRequest: envelope.request })}::jsonb,clock_timestamp())`);
      await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
        VALUES(${id}::uuid,${promiseId}::uuid,${solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,active_budget_seconds,state,attempts)
        VALUES(${unitId}::uuid,${workId}::uuid,${alpha},${ordinal},'precise','{}','classification regression','fixture',900,'gap',1)`);
      await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,sim_job_id,execution_recipe_id,outcome,finished_at)
        VALUES(${token}::uuid,${unitId}::uuid,'settled-fixture',clock_timestamp(),${id}::uuid,${recipeId},'failed',clock_timestamp())`);
      await db.execute(sql`INSERT INTO results(id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,status,source)
        VALUES(${resultId}::uuid,${context.airfoil_id}::uuid,${setup.bcId}::uuid,${setup.revisionId}::uuid,${alpha},'pending','queued')`);
      await db.execute(sql`INSERT INTO result_attempts(id,result_id,sim_job_id,airfoil_id,bc_id,simulation_preset_revision_id,aoa_deg,status,source,regime,
        valid_for_polar,converged,unsteady,stalled,first_order_fallback,cl,cd,cm,engine_job_id,engine_case_slug,evidence_payload,
        method_key,solver_implementation_id,solver_runtime_build_id)
        VALUES(${rawId}::uuid,${resultId}::uuid,${id}::uuid,${context.airfoil_id}::uuid,${setup.bcId}::uuid,${setup.revisionId}::uuid,${alpha},
        'done','solved','rans',true,true,false,false,false,0.6,0.02,-0.03,${id},${payload.case_slug},${JSON.stringify(payload)}::jsonb,
        ${payload.method_key},${provenance.solverImplementationId}::uuid,${provenance.solverRuntimeBuildId}::uuid)`);
      const digest = analysisContentHash({ rawId, manifestSha256 });
      const identity = { bucket: "isolated-classification", objectKey: `evidence/${digest}.tar.zst`, generation: "1",
        storedSha256: digest, storedByteSize: 500, tarSha256: analysisContentHash({ digest }), tarByteSize: 8192,
        crc32c: "ImIEBA==", manifestSha256, manifestByteSize: bytes.byteLength, zstdLevel: 3, bundledFileCount: 1, verifiedAt: new Date() };
      const owner = { ...provenance, resultId, resultAttemptId: rawId, airfoilId: airfoil.id, simJobId: id,
        engineJobId: id, engineCaseSlug: payload.case_slug, methodKey: payload.method_key, aoaDeg: alpha };
      const [bundle, manifest] = await db.insert(solverEvidenceArtifacts).values([
        { ...owner, kind: "engine_bundle", storageKey: identity.objectKey, mimeType: "application/zstd",
          sha256: digest, byteSize: identity.storedByteSize },
        { ...owner, kind: "manifest", storageKey: `${identity.objectKey}.manifest`, mimeType: "application/json",
          sha256: manifestSha256, byteSize: bytes.byteLength },
      ]).returning();
      await registerVerifiedBrokeredEvidenceArchive(db, {
        resultId, resultAttemptId: rawId, sourceArtifactId: bundle.id, manifestArtifactId: manifest.id,
        evidenceBase: payload.case_slug, identity, memberSet: parseEvidenceManifest(bytes).memberSet,
      });
      expect(await db.execute(sql`SELECT ${steadySchemeStatusSql(rawId)} AS status`)).toEqual([{ status: "matched" }]);
      await db.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds)
        VALUES(${token}::uuid,${rawId}::uuid,${analysisContentHash(payload)},48)`);
      await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
        VALUES(${id}::uuid,${id},${context.epoch_id}::uuid,${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},${proof.observed_at}::timestamptz)`);
      await db.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
        VALUES(${id}::uuid,1,${report.contentSignature},${JSON.stringify(report.report)}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_remote_evidence_receipts(sim_job_id,sequence,point_content_signature,result_attempt_id,
        remote_result_id,remote_result_attempt_id,received_at) VALUES(${id}::uuid,1,${pointSignature},${rawId}::uuid,
        ${randomUUID()}::uuid,${randomUUID()}::uuid,${new Date(ordinal * 1000).toISOString()}::timestamptz)`);
    }
    // Scope the background scan to these rollback-only jobs; all production
    // selector predicates and the native verifier still run against real tables.
    // View definitions cannot contain query parameters. Both literals below
    // are UUIDs generated by this fixture, never external input.
    await db.execute(sql.raw(`CREATE TEMP VIEW progressive_remote_evidence_receipts AS
      SELECT * FROM public.progressive_remote_evidence_receipts
      WHERE sim_job_id IN ('${jobs[0].id}'::uuid,'${jobs[1].id}'::uuid)`));
    const before = await db.execute(sql`SELECT id,evidence_payload FROM result_attempts WHERE id IN (${jobs[0].rawId}::uuid,${jobs[1].rawId}::uuid) ORDER BY id`);
    let calls = 0;
    const sourceFailure = new Error("private-source-token-must-not-be-logged");
    const broken = new Proxy(db, { get(target, property) {
      if (property === "transaction") return async (...args: Parameters<DB["transaction"]>) => {
        if (++calls === 1) throw sourceFailure;
        return target.transaction(...args);
      };
      const value = Reflect.get(target, property);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    const diagnostic = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      expect(await classifyRetainedProgressiveEvidence(broken, { cursor: {}, limit: 2 })).toBe(1);
      expect(phaseDiagnostics.phase.mock.calls).toEqual([
        ["retained_classification_job"], ["retained_classification_job"],
      ]);
      const verdicts = await db.execute(sql`SELECT result_attempt_id,state,reasons FROM result_classifications
        WHERE result_attempt_id IN (${jobs[0].rawId}::uuid,${jobs[1].rawId}::uuid)`);
      expect(verdicts).toEqual([{ result_attempt_id: jobs[1].rawId, state: "needs_urans", reasons: ["missing-rans-hold-certificate"] }]);
      expect(diagnostic).toHaveBeenCalledWith(JSON.stringify({ component: "progressive-terminal-evidence-classification",
        jobId: jobs[0].id, reason: "job-classification-failed" }));
      expect(JSON.stringify(diagnostic.mock.calls)).not.toContain(sourceFailure.message);
      await expect(classifyRetainedProgressiveEvidence(broken, { jobIds: [jobs[0].id] })).resolves.toBe(1);
      expect(phaseDiagnostics.phase.mock.calls).toEqual([
        ["retained_classification_job"], ["retained_classification_job"], ["retained_classification_job"],
      ]);
      expect(await db.execute(sql`SELECT id,evidence_payload FROM result_attempts WHERE id IN (${jobs[0].rawId}::uuid,${jobs[1].rawId}::uuid) ORDER BY id`)).toEqual(before);
      expect((await db.execute(sql`SELECT current_result_attempt_id FROM results WHERE id IN (${jobs[0].resultId}::uuid,${jobs[1].resultId}::uuid)`))
        .every(row => row.current_result_attempt_id === null)).toBe(true);
    } finally { diagnostic.mockRestore(); }
    throw rollback;
  }).catch(error => { if (error !== rollback) throw error; });
});
